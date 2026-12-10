"""Command-line entry point for offline fixtures and guarded medallion stages."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path

from pydantic import ValidationError

from .bronze import BronzeIngestionError, BronzeIngestor
from .corpus import CorpusError, CorpusPublisher
from .config import GeneratorConfig
from .databricks_sql import (
    DatabricksBronzeStore,
    DatabricksCliSqlExecutor,
    DatabricksStatementError,
)
from .databricks_corpus import DatabricksCorpusStore
from .databricks_gold import DatabricksGoldStore
from .databricks_silver import DatabricksSilverStore
from .evaluator_cases import (
    EvaluatorCaseError,
    load_evaluator_set,
    validate_evaluation_cases,
)
from .fixture_validation import validate_all_fixtures
from .generator import generate_dataset
from .gold import GoldDiagnosticReader, GoldError, GoldPublisher
from .retrieval_expected import load_expected_set, validate_evaluator_mapping
from .retrieval_scoring import score_retrieval
from .retrieval_scoring_contract import ScoringError
from .silver import SilverError, SilverNormalizer
from .sql import write_fixture
from .staged_fixture import StagedFixtureError, write_staged_fixture


def _scenario_clock(value: str) -> datetime:
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise argparse.ArgumentTypeError("use an ISO-8601 timestamp with an explicit offset") from error


def _diagnostic_timestamp(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            "use an ISO-8601 timestamp with an explicit offset"
        ) from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError("use an ISO-8601 timestamp with an explicit offset")
    return parsed


def _add_fixture_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--scenario",
        choices=("walkthrough-a", "walkthrough-b", "walkthrough-c", "fleet-v2"),
        default="walkthrough-a",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--scenario-clock-utc",
        type=_scenario_clock,
        default=datetime.fromisoformat("2030-04-15T14:20:00+00:00"),
        help="ISO-8601 reference timestamp with an explicit offset",
    )
    parser.add_argument("--traffic-scale", type=float, default=1.0)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m synthetic_incidents",
        description=(
            "Generate local fixtures and run legacy SQL verification commands. "
            "Transform stages run as Databricks notebooks; see docs/notebook-pipeline.md."
        ),
    )
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate", help="generate one walkthrough fixture")
    _add_fixture_arguments(generate)
    generate.add_argument("--output-dir", type=Path, required=True)

    stage = commands.add_parser(
        "stage-fixture",
        help="write one deterministic staged fixture for the Bronze notebook",
    )
    _add_fixture_arguments(stage)
    stage.add_argument("--output-dir", type=Path, required=True)

    ingest = commands.add_parser(
        "ingest-bronze",
        help="legacy local verification: guard and ingest a fixture into Bronze",
    )
    _add_fixture_arguments(ingest)
    ingest.add_argument("--profile", required=True, help="authenticated Databricks CLI profile")
    ingest.add_argument("--warehouse-id", required=True, help="explicit SQL warehouse ID")
    silver = commands.add_parser(
        "normalize-silver",
        help="legacy local verification: normalize one guarded Bronze batch into Silver",
    )
    silver.add_argument("--profile", required=True, help="authenticated Databricks CLI profile")
    silver.add_argument("--warehouse-id", required=True, help="explicit SQL warehouse ID")
    silver.add_argument("--batch-id", required=True, help="completed Bronze batch ID")


    corpus = commands.add_parser(
        "publish-corpus",
        help=(
            "legacy local verification: store allowed documents in the Bronze Volume "
            "and publish a Gold retrieval manifest"
        ),
    )
    corpus.add_argument("--profile", required=True, help="authenticated Databricks CLI profile")
    corpus.add_argument("--warehouse-id", required=True, help="explicit SQL warehouse ID")
    corpus.add_argument("--batch-id", required=True, help="SILVER_COMPLETE document batch ID")
    corpus.add_argument(
        "--manifest-version",
        required=True,
        help="immutable retrieval allowlist version",
    )
    gold = commands.add_parser(
        "publish-gold",
        help=(
            "legacy local verification: publish an immutable, cutoff-bounded "
            "incident diagnostic timeline"
        ),
    )
    gold.add_argument("--profile", required=True, help="authenticated Databricks CLI profile")
    gold.add_argument("--warehouse-id", required=True, help="explicit SQL warehouse ID")
    gold.add_argument("--incident-id", required=True, help="Silver incident ID")
    gold.add_argument(
        "--diagnostic-cutoff-utc",
        type=_diagnostic_timestamp,
        required=True,
        help="explicit ISO-8601 observation cutoff with an offset",
    )
    gold.add_argument(
        "--window-start-utc",
        type=_diagnostic_timestamp,
        help="optional event-window start inside the incident window",
    )
    gold.add_argument(
        "--window-end-utc",
        type=_diagnostic_timestamp,
        help="optional exclusive event-window end inside the incident window",
    )

    query_gold = commands.add_parser(
        "query-gold",
        help="read a bounded published timeline and its current as-of telemetry gaps",
    )
    query_gold.add_argument("--profile", required=True, help="authenticated Databricks CLI profile")
    query_gold.add_argument("--warehouse-id", required=True, help="explicit SQL warehouse ID")
    query_gold.add_argument("--incident-id", required=True, help="Silver incident ID")
    query_gold.add_argument(
        "--diagnostic-cutoff-utc",
        type=_diagnostic_timestamp,
        required=True,
        help="explicit ISO-8601 observation cutoff with an offset",
    )
    query_gold.add_argument(
        "--window-start-utc",
        type=_diagnostic_timestamp,
        help="optional event-window start inside the incident window",
    )
    query_gold.add_argument(
        "--window-end-utc",
        type=_diagnostic_timestamp,
        help="optional exclusive event-window end inside the incident window",
    )
    query_gold.add_argument("--max-rows", type=int, default=1000)
    query_gold.add_argument("--alert-event-id", help="optional alert event for dependency context")


    validate_cases = commands.add_parser(
        "validate-eval-cases",
        help="validate private evaluator cases against regenerated fixtures and public inputs",
    )
    validate_cases.add_argument(
        "--evaluator-file",
        type=Path,
        default=Path("data/private/s02-t09-evaluator-only.json"),
        help="private evaluator rubric under the ignored project data directory",
    )
    validate_cases.add_argument(
        "--public-inputs",
        type=Path,
        default=Path("data/public/historical-agent-inputs.json"),
        help="agent-visible input file to check for separation",
    )
    validate_cases.add_argument(
        "--repo-root",
        type=Path,
        default=Path("."),
        help=(
            "tree to scan for a leaked evaluator sentinel; the ignored data directory is excluded"
        ),
    )
    validate_cases.add_argument(
        "--profile",
        help="optional Databricks CLI profile for read-only Gold reconciliation",
    )
    validate_cases.add_argument(
        "--warehouse-id",
        help="optional SQL warehouse ID for read-only Gold reconciliation",
    )

    validate_fixtures = commands.add_parser(
        "validate-fixtures",
        help="validate generated v1 and fleet-v2 fixtures locally and write a body-free report",
    )
    _add_fixture_arguments(validate_fixtures)
    validate_fixtures.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="directory for validation.json and validation.md (no body text or labels)",
    )

    score_retrieval_parser = commands.add_parser(
        "score-retrieval",
        help="score local body-free retrieval exports against private expected evidence",
    )
    score_retrieval_parser.add_argument(
        "--expected-set",
        type=Path,
        default=Path("data/private/retrieval-expected-evidence.json"),
        help="private expected-evidence document under the ignored data directory",
    )
    score_retrieval_parser.add_argument(
        "--results",
        type=Path,
        action="append",
        required=True,
        help=(
            "body-free retrieval export; repeat for multiple files. One call must "
            "contain one comparison configuration"
        ),
    )
    score_retrieval_parser.add_argument(
        "--evaluator",
        dest="evaluator",
        type=Path,
        help="optional private evaluator set used to check mapping references",
    )
    score_retrieval_parser.add_argument(
        "--summary-out",
        type=Path,
        help="optional path for a leak-safe JSON summary with no labels or spans",
    )

    return parser


def _load_scoring_envelopes(paths: Sequence[Path]) -> tuple[dict[str, object], ...]:
    """Read one envelope, a list of envelopes, or a ``{"results": [...]}`` file."""
    envelopes: list[dict[str, object]] = []
    for path in paths:
        payload = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(payload, Mapping) and "results" in payload:
            values = payload["results"]
        elif isinstance(payload, list):
            values = payload
        else:
            values = [payload]
        if not isinstance(values, list) or not values:
            raise ScoringError("EXPORT_INVALID", "EXPORT", "A results file has no envelopes")
        for value in values:
            if not isinstance(value, dict):
                raise ScoringError("EXPORT_INVALID", "EXPORT", "A result envelope must be an object")
            envelopes.append(value)
    return tuple(envelopes)


def _config(arguments: argparse.Namespace, parser: argparse.ArgumentParser) -> GeneratorConfig:
    try:
        return GeneratorConfig(
            scenario=arguments.scenario,
            seed=arguments.seed,
            scenario_clock_utc=arguments.scenario_clock_utc,
            traffic_scale=arguments.traffic_scale,
        )
    except ValidationError as error:
        parser.error(str(error))
        raise AssertionError("argparse.error must exit")


def main(argv: Sequence[str] | None = None) -> int:
    """Generate local fixtures or run legacy guarded verification commands."""
    parser = _parser()
    arguments = parser.parse_args(argv)

    if arguments.command == "validate-eval-cases":
        try:
            report = validate_evaluation_cases(
                arguments.evaluator_file,
                arguments.public_inputs,
                repo_root=arguments.repo_root,
                profile=arguments.profile,
                warehouse_id=arguments.warehouse_id,
            )
        except (EvaluatorCaseError, OSError, ValueError) as error:
            parser.error(str(error))
        print(report.render())
        return 0

    if arguments.command == "validate-fixtures":
        base = _config(arguments, parser)
        fleet_dataset = generate_dataset(
            GeneratorConfig(
                scenario="fleet-v2",
                seed=base.seed,
                scenario_clock_utc=base.scenario_clock_utc,
                traffic_scale=base.traffic_scale,
            )
        )
        v1_datasets = tuple(
            generate_dataset(
                GeneratorConfig(
                    scenario=scenario,
                    seed=base.seed,
                    scenario_clock_utc=base.scenario_clock_utc,
                    traffic_scale=base.traffic_scale,
                )
            )
            for scenario in ("walkthrough-a", "walkthrough-b", "walkthrough-c")
        )
        report = validate_all_fixtures(
            fleet_dataset=fleet_dataset, v1_datasets=v1_datasets
        )
        try:
            arguments.output_dir.mkdir(parents=True, exist_ok=True)
            (arguments.output_dir / "validation.json").write_text(
                json.dumps(report.as_dict(), indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            (arguments.output_dir / "validation.md").write_text(
                report.to_markdown(), encoding="utf-8"
            )
        except OSError as error:
            parser.error(str(error))
        print(
            f"Fixture validation {report.verdict}: "
            f"{len(report.checks)} checks, failures={list(report.failure_codes)}"
        )
        print(arguments.output_dir / "validation.json")
        print(arguments.output_dir / "validation.md")
        return 0 if report.passed else 1

    if arguments.command == "score-retrieval":
        try:
            expected_set = load_expected_set(arguments.expected_set)
            if arguments.evaluator is not None:
                validate_evaluator_mapping(
                    expected_set, load_evaluator_set(arguments.evaluator)
                )
            envelopes = _load_scoring_envelopes(arguments.results)
            report = score_retrieval(expected_set, envelopes)
            if arguments.summary_out is not None:
                arguments.summary_out.write_text(
                    json.dumps(report.summary(), ensure_ascii=False, indent=2, sort_keys=True)
                    + "\n",
                    encoding="utf-8",
                )
        except (EvaluatorCaseError, ScoringError, OSError, ValueError) as error:
            parser.error(str(error))
        print(report.render())
        return 0

    if arguments.command == "normalize-silver":
        try:
            result = SilverNormalizer(
                DatabricksSilverStore(
                    DatabricksCliSqlExecutor(arguments.profile, arguments.warehouse_id)
                )
            ).normalize(arguments.batch_id)
        except (
            SilverError,
            DatabricksStatementError,
            OSError,
            ValueError,
        ) as error:
            parser.error(str(error))
        print(
            f"Silver batch {result.batch_id} {result.status}: "
            f"{result.normalized_count} normalized, "
            f"{result.quarantined_count} quarantined from {result.source_count} source rows"
        )
        return 0

    if arguments.command == "publish-corpus":
        try:
            result = CorpusPublisher(
                DatabricksCorpusStore(
                    DatabricksCliSqlExecutor(arguments.profile, arguments.warehouse_id),
                    arguments.profile,
                )
            ).publish(arguments.batch_id, arguments.manifest_version)
        except (
            CorpusError,
            DatabricksStatementError,
            OSError,
            ValueError,
        ) as error:
            parser.error(str(error))
        print(
            f"Corpus batch {result.batch_id} published as manifest "
            f"{result.manifest_version}: {result.document_count} allowlisted documents "
            f"at {result.volume_uri}"
        )
        return 0

    if arguments.command == "query-gold":
        try:
            gold_store = DatabricksGoldStore(
                DatabricksCliSqlExecutor(arguments.profile, arguments.warehouse_id)
            )
            result = GoldDiagnosticReader(gold_store).query(
                arguments.incident_id,
                arguments.diagnostic_cutoff_utc,
                window_start_utc=arguments.window_start_utc,
                window_end_utc=arguments.window_end_utc,
                max_rows=arguments.max_rows,
            )
            alert_context: tuple[dict[str, object], ...] = ()
            if arguments.alert_event_id is not None:
                alert_context = gold_store.query_alert_dependency_context(
                    arguments.incident_id,
                    arguments.diagnostic_cutoff_utc,
                    result.context.window_start_utc,
                    result.context.window_end_utc,
                    arguments.alert_event_id,
                    max_rows=arguments.max_rows,
                )
        except (
            GoldError,
            DatabricksStatementError,
            OSError,
            ValueError,
        ) as error:
            parser.error(str(error))
        print(f"Service scope: {', '.join(result.context.scope_service_ids)}")
        for row in result.timeline_rows:
            print(json.dumps(dict(row.values), ensure_ascii=False, sort_keys=True, default=str))
        for gap in result.context.missing_telemetry:
            print(
                "NO_OBSERVATION "
                f"service={gap.service_id} type={gap.evidence_type} "
                f"window=[{gap.window_start_utc.isoformat()}, {gap.window_end_utc.isoformat()})"
            )
        if arguments.alert_event_id is not None:
            print("Alert → service/dependency → metric context:")
            for row in alert_context:
                print(json.dumps(row, ensure_ascii=False, sort_keys=True, default=str))
        return 0

    if arguments.command == "publish-gold":
        try:
            result = GoldPublisher(
                DatabricksGoldStore(
                    DatabricksCliSqlExecutor(arguments.profile, arguments.warehouse_id)
                )
            ).publish(
                arguments.incident_id,
                arguments.diagnostic_cutoff_utc,
                window_start_utc=arguments.window_start_utc,
                window_end_utc=arguments.window_end_utc,
            )
        except (
            GoldError,
            DatabricksStatementError,
            OSError,
            ValueError,
        ) as error:
            parser.error(str(error))
        print(
            f"Gold incident {result.incident_id} at "
            f"{result.diagnostic_cutoff_utc.isoformat()}: "
            f"{result.timeline_count} evidence rows in "
            f"[{result.window_start_utc.isoformat()}, {result.window_end_utc.isoformat()})"
        )
        print(f"Service scope: {', '.join(result.scope_service_ids)}")
        for evidence_type, count in result.evidence_counts.items():
            print(f"{evidence_type}: {count}")
        if result.missing_telemetry:
            for gap in result.missing_telemetry:
                print(
                    f"No {gap.evidence_type} observations for {gap.service_id} "
                    "in the requested window"
                )
        else:
            print("Metric, log, and trace observations were present for every in-scope service.")
        return 0

    config = _config(arguments, parser)
    dataset = generate_dataset(config)

    if arguments.command == "generate":
        paths = write_fixture(dataset, arguments.output_dir)
        print(
            f"Generated {len(dataset.records)} synthetic records; "
            f"logical_sha256={dataset.logical_sha256}"
        )
        for path in paths:
            print(path)
        return 0

    if arguments.command == "stage-fixture":
        try:
            manifest_path = write_staged_fixture(dataset, arguments.output_dir)
        except (StagedFixtureError, OSError, ValueError) as error:
            parser.error(str(error))
        print(
            f"Staged {len(dataset.records)} records for batch {dataset.batch_id}; "
            f"logical_sha256={dataset.logical_sha256}"
        )
        print(manifest_path)
        return 0

    if arguments.command == "ingest-bronze":
        try:
            result = BronzeIngestor(
                DatabricksBronzeStore(
                    DatabricksCliSqlExecutor(arguments.profile, arguments.warehouse_id)
                )
            ).ingest(dataset)
        except (
            BronzeIngestionError,
            DatabricksStatementError,
            OSError,
            ValueError,
        ) as error:
            parser.error(str(error))
        print(
            f"Bronze batch {result.batch_id} verified: "
            f"{result.record_count} source records from {result.source_count} sources"
        )
        return 0

    parser.error("a command is required")
    raise AssertionError("argparse.error must exit")


