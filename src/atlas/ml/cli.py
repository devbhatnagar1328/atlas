"""Commands for reproducible local ML data, evaluation, and training."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from atlas.ml.dataset import build_datasets
from atlas.ml.training import evaluate_bundle


def main() -> None:
    parser = argparse.ArgumentParser(prog="atlas-ml")
    parser.add_argument("command", choices=("build-data", "evaluate", "train"))
    parser.add_argument("--output-dir", default="artifacts/ml")
    parser.add_argument("--tracking-uri", default=None)
    parser.add_argument("--seed", type=int, default=41)
    parser.add_argument("--lookback-seconds", type=int, default=300)
    parser.add_argument("--cadence-seconds", type=int, default=30)
    args = parser.parse_args()
    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=True)
    if args.command == "build-data":
        bundle = build_datasets(lookback_seconds=args.lookback_seconds,
            cadence_seconds=args.cadence_seconds)
        report = evaluate_bundle(bundle)
        for name, samples in (("incident_classification", bundle.classification),
                              ("severity_prediction", bundle.severity),
                              ("failure_risk", bundle.failure_risk)):
            dataset_path = output / "datasets" / f"{name}.jsonl"
            dataset_path.parent.mkdir(parents=True, exist_ok=True)
            dataset_path.write_text("".join(json.dumps({"task": name, "label": sample.label,
                "run_group": sample.group, "scenario_id": sample.scenario_id, "seed": sample.seed,
                "prediction_at": sample.prediction_at.isoformat(), "features": sample.features},
                sort_keys=True, allow_nan=False) + "\n" for sample in samples))
        path = output / "dataset-report.json"
    elif args.command == "evaluate":
        report = evaluate_bundle(build_datasets(lookback_seconds=args.lookback_seconds,
            cadence_seconds=args.cadence_seconds))
        path = output / "evaluation.json"
    else:
        from atlas.ml.training import run_training
        report = run_training(artifact_dir=output, tracking_uri=args.tracking_uri, seed=args.seed,
            lookback_seconds=args.lookback_seconds, cadence_seconds=args.cadence_seconds)
        path = output / "evaluation.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, sort_keys=True))
    print(json.dumps({"report_path": str(path), "manifest": report["manifest"],
        "model_selection": report.get("model_selection")}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
