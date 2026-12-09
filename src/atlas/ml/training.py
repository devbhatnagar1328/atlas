"""CPU-friendly, run-grouped ML evaluation and local MLflow tracking."""
from __future__ import annotations

import hashlib
import json
import os
from collections import Counter
from pathlib import Path
from typing import Any

import joblib
import mlflow
import sklearn
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (confusion_matrix, f1_score, precision_recall_fscore_support,
                             precision_score, recall_score, average_precision_score,
                             brier_score_loss)
from sklearn.model_selection import LeaveOneGroupOut
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from atlas.ml import FEATURE_SCHEMA_VERSION
from atlas.ml.dataset import DatasetBundle, SEVERITY_ORDER, Sample, build_datasets
from atlas.ml.features import FEATURE_NAMES

RANDOM_SEED = 41
TASK_CLASSES = {
    "incident_classification": ("deployment_regression", "dependency_failure", "resource_saturation", "traffic_spike", "queue_backlog_failure"),
    "severity_prediction": SEVERITY_ORDER,
    "failure_risk": ("no_failure_within_30m", "failure_within_30m"),
}


def _matrix(samples: tuple[Sample, ...] | list[Sample]):
    return [[sample.features[name] for name in FEATURE_NAMES] for sample in samples]


def _estimator(family: str):
    if family == "majority":
        return Pipeline([("imputer", SimpleImputer(strategy="constant", fill_value=0.)),
                         ("model", DummyClassifier(strategy="prior"))])
    if family == "logistic_regression":
        return Pipeline([("imputer", SimpleImputer(strategy="constant", fill_value=0.)),
            ("scale", StandardScaler()), ("model", LogisticRegression(max_iter=500,
                class_weight="balanced", random_state=RANDOM_SEED))])
    if family == "random_forest":
        return Pipeline([("imputer", SimpleImputer(strategy="constant", fill_value=0.)),
            ("model", RandomForestClassifier(n_estimators=80, max_depth=4, min_samples_leaf=2,
                class_weight="balanced", random_state=RANDOM_SEED, n_jobs=1))])
    raise ValueError(f"unknown estimator family {family!r}")


def _fit_estimator(family: str, features, labels):
    """Use an explicit constant fallback when a temporal fold lacks classes."""
    fallback = family != "majority" and len(set(labels)) < 2
    model = _estimator("majority" if fallback else family)
    model.fit(features, labels)
    return model, fallback


def _grouped_predictions(samples: tuple[Sample, ...], family: str, classes: tuple[str, ...]):
    if len({sample.group for sample in samples}) < 2:
        return None, [], []
    x, y, groups = _matrix(samples), [s.label for s in samples], [s.group for s in samples]
    predictions: list[str] = []
    actual: list[str] = []
    boundaries = []
    fallbacks = 0
    splitter = LeaveOneGroupOut()
    for train_idx, test_idx in splitter.split(x, y, groups):
        train_groups = sorted({groups[i] for i in train_idx})
        test_groups = sorted({groups[i] for i in test_idx})
        model, fallback = _fit_estimator(family, [x[i] for i in train_idx], [y[i] for i in train_idx])
        fallbacks += fallback
        fold_predictions = list(model.predict([x[i] for i in test_idx]))
        predictions.extend(fold_predictions)
        actual.extend(y[i] for i in test_idx)
        boundaries.append({"train_groups": train_groups, "test_groups": test_groups,
            "train_time_min": min(samples[i].prediction_at for i in train_idx).isoformat(),
            "train_time_max": max(samples[i].prediction_at for i in train_idx).isoformat(),
            "test_time_min": min(samples[i].prediction_at for i in test_idx).isoformat(),
            "test_time_max": max(samples[i].prediction_at for i in test_idx).isoformat(),
            "training_classes": sorted({y[i] for i in train_idx}), "constant_fallback": fallback})
    report = _classification_metrics(actual, predictions, classes)
    report["constant_fallback_folds"] = fallbacks
    return report, boundaries, list(zip(actual, predictions))


def _grouped_risk_predictions(samples: tuple[Sample, ...], family: str):
    if len({sample.group for sample in samples}) < 2:
        return None, [], []
    x, y, groups = _matrix(samples), [sample.label for sample in samples], [s.group for s in samples]
    actual: list[int] = []
    probabilities: list[float] = []
    boundaries = []
    fallbacks = 0
    splitter = LeaveOneGroupOut()
    for train_idx, test_idx in splitter.split(x, y, groups):
        model, fallback = _fit_estimator(family, [x[i] for i in train_idx], [y[i] for i in train_idx])
        fallbacks += fallback
        classes = list(model.classes_)
        positive_index = classes.index("failure_within_30m") if "failure_within_30m" in classes else None
        fold_probs = (model.predict_proba([x[i] for i in test_idx])[:, positive_index]
                      if positive_index is not None else [0.] * len(test_idx))
        probabilities.extend(float(p) for p in fold_probs)
        actual.extend(int(y[i] == "failure_within_30m") for i in test_idx)
        boundaries.append({"train_groups": sorted({groups[i] for i in train_idx}),
            "test_groups": sorted({groups[i] for i in test_idx}),
            "train_time_min": min(samples[i].prediction_at for i in train_idx).isoformat(),
            "train_time_max": max(samples[i].prediction_at for i in train_idx).isoformat(),
            "test_time_min": min(samples[i].prediction_at for i in test_idx).isoformat(),
            "test_time_max": max(samples[i].prediction_at for i in test_idx).isoformat(),
            "constant_fallback": fallback})
    result = risk_metrics(actual, probabilities)
    result["constant_fallback_folds"] = fallbacks
    return result, boundaries, list(zip(actual, probabilities))


def risk_metrics(actual: list[int], probabilities: list[float], *, threshold: float = .5) -> dict[str, Any]:
    """Probability and threshold metrics for a fully observed binary risk set."""
    if not actual or len(actual) != len(probabilities):
        raise ValueError("risk metrics require aligned, non-empty labels and probabilities")
    predicted = [int(value >= threshold) for value in probabilities]
    result: dict[str, Any] = {"threshold": threshold,
        "precision": float(precision_score(actual, predicted, zero_division=0)),
        "recall": float(recall_score(actual, predicted, zero_division=0)),
        "f1": float(f1_score(actual, predicted, zero_division=0)),
        "brier_score": float(brier_score_loss(actual, probabilities)),
        "confusion_matrix": confusion_matrix(actual, predicted, labels=[0, 1]).tolist()}
    result["pr_auc"] = (float(average_precision_score(actual, probabilities))
                        if len(set(actual)) == 2 else None)
    bins = []
    for low, high in ((0., .2), (.2, .4), (.4, .6), (.6, .8), (.8, 1.000001)):
        indices = [i for i, probability in enumerate(probabilities) if low <= probability < high]
        if indices:
            bins.append({"lower": low, "upper": high, "count": len(indices),
                "mean_probability": sum(probabilities[i] for i in indices) / len(indices),
                "observed_rate": sum(actual[i] for i in indices) / len(indices)})
    result["calibration_bins"] = bins
    return result


def _classification_metrics(actual: list[str], predicted: list[str], classes: tuple[str, ...]) -> dict[str, Any]:
    p, r, f, support = precision_recall_fscore_support(actual, predicted, labels=list(classes), zero_division=0)
    result: dict[str, Any] = {"macro_f1": float(f1_score(actual, predicted, labels=list(classes), average="macro", zero_division=0)),
        "per_class": {label: {"precision": float(p[i]), "recall": float(r[i]),
                               "f1": float(f[i]), "support": int(support[i])}
                       for i, label in enumerate(classes)},
        "confusion_matrix": confusion_matrix(actual, predicted, labels=list(classes)).tolist(),
        "labels": list(classes), "n_samples": len(actual)}
    return result


def _task_eval(samples: tuple[Sample, ...], task: str) -> dict[str, Any]:
    classes = TASK_CLASSES[task]
    group_count = len({s.group for s in samples})
    label_counts = dict(sorted(Counter(s.label for s in samples).items()))
    base = {"task": task, "n_samples": len(samples), "independent_runs": group_count,
            "class_distribution": label_counts}
    if not samples:
        return {**base, "status": "not_estimable", "reason": "no complete uncensored labels"}
    if group_count < 2:
        return {**base, "status": "not_estimable", "reason": "fewer than two independent run groups"}
    models: dict[str, Any] = {}
    boundaries = None
    for family in ("majority", "logistic_regression", "random_forest"):
        if task == "failure_risk":
            report, split_boundaries, _pairs = _grouped_risk_predictions(samples, family)
        else:
            report, split_boundaries, pairs = _grouped_predictions(samples, family, classes)
        models[family] = report
        boundaries = split_boundaries
    for family, report in models.items():
        if task == "severity_prediction":
            order = {name: index for index, name in enumerate(SEVERITY_ORDER)}
            pairs = _grouped_predictions(samples, family, classes)[2]
            errors = [order[pred] - order[truth] for truth, pred in pairs]
            abs_errors = [abs(error) for error in errors]
            report["mean_absolute_class_error"] = sum(abs_errors) / len(abs_errors) if errors else 0.
            under = [error for error in errors if error > 0]
            report["underestimation_rate"] = len(under) / len(errors) if errors else 0.
            report["mean_underestimation_magnitude"] = sum(under) / len(errors) if errors else 0.
        report["validated_for_inference"] = False
    return {**base, "status": "exploratory_only", "split_strategy": "leave-one-complete-scenario-run-out",
            "folds": boundaries, "models": models,
            "selection": None, "limitation": "Only five independent runs exist; held-out folds omit the held-out family or severity class from training."}


def _artifact_metadata(task: str, family: str, samples: tuple[Sample, ...], path: Path,
                       feature_config: dict[str, int]) -> dict[str, Any]:
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return {"task": task, "model_family": family, "model_version": digest[:16],
        "feature_schema_version": FEATURE_SCHEMA_VERSION, "feature_names": list(FEATURE_NAMES),
        "feature_config": feature_config,
        "trained_rows": len(samples), "scenario_runs": sorted({s.group for s in samples}),
        "training_time_min": min(s.prediction_at for s in samples).isoformat(),
        "training_time_max": max(s.prediction_at for s in samples).isoformat(),
        "random_seed": RANDOM_SEED, "sklearn_version": sklearn.__version__,
        "validated_for_inference": False, "artifact_sha256": digest}


def evaluate_bundle(bundle: DatasetBundle) -> dict[str, Any]:
    manifest = {"dataset_version": "atlas-scenarios-v1", "feature_schema_version": FEATURE_SCHEMA_VERSION,
        "scenario_manifest": list(bundle.scenario_manifest), "failure_horizon_seconds": 1800,
        "classification_rows": len(bundle.classification), "severity_rows": len(bundle.severity),
        "risk_rows": len(bundle.failure_risk), "risk_censored_rows": bundle.failure_risk_censored,
        "independent_scenario_runs": len(bundle.scenario_manifest),
        "feature_config": {"lookback_seconds": bundle.lookback_seconds,
            "telemetry_cadence_seconds": bundle.cadence_seconds}}
    tasks = {"incident_classification": bundle.classification,
        "severity_prediction": bundle.severity, "failure_risk": bundle.failure_risk}
    return {"manifest": manifest, "tasks": {task: _task_eval(samples, task)
        for task, samples in tasks.items()}, "model_artifacts": [],
        "model_selection": "none; no task has enough independent runs for validated inference"}


def run_training(*, artifact_dir: str | Path = "artifacts/ml",
                 tracking_uri: str | None = None, seed: int = RANDOM_SEED,
                 lookback_seconds: int = 300, cadence_seconds: int = 30) -> dict[str, Any]:
    """Train exploratory artifacts and log all runs; select none without valid evidence."""
    global RANDOM_SEED
    RANDOM_SEED = seed
    bundle = build_datasets(lookback_seconds=lookback_seconds, cadence_seconds=cadence_seconds)
    output = Path(artifact_dir)
    output.mkdir(parents=True, exist_ok=True)
    manifest = evaluate_bundle(bundle)["manifest"]
    tasks = {"incident_classification": bundle.classification,
        "severity_prediction": bundle.severity, "failure_risk": bundle.failure_risk}
    report = evaluate_bundle(bundle)
    local_sqlite_uri = f"sqlite:///{(output / 'mlflow.db').resolve()}"
    mlflow.set_tracking_uri(tracking_uri or os.getenv("ATLAS_MLFLOW_TRACKING_URI", local_sqlite_uri))
    experiment_name = "ATLAS-Milestone-4-ML"
    client = mlflow.MlflowClient()
    experiment = client.get_experiment_by_name(experiment_name)
    if experiment is None:
        artifact_root = output / "mlflow-artifacts"
        artifact_root.mkdir(parents=True, exist_ok=True)
        experiment_id = client.create_experiment(experiment_name,
            artifact_location=artifact_root.resolve().as_uri())
        mlflow.set_experiment(experiment_id=experiment_id)
    else:
        mlflow.set_experiment(experiment_id=experiment.experiment_id)
    for task, samples in tasks.items():
        families = ("majority", "logistic_regression", "random_forest")
        if not samples:
            with mlflow.start_run(run_name=f"{task}-not-estimable-seed-{seed}"):
                mlflow.log_params({"task": task, "dataset_version": "atlas-scenarios-v1",
                    "feature_schema_version": FEATURE_SCHEMA_VERSION, "random_seed": seed,
                    "rows": 0, "independent_runs": 0})
                mlflow.log_dict(manifest, "dataset_manifest.json")
                mlflow.log_dict(report["tasks"][task], "evaluation.json")
            continue
        for family in families:
            run_name = f"{task}-{family}-seed-{seed}"
            with mlflow.start_run(run_name=run_name) as run:
                mlflow.log_params({"task": task, "model_family": family,
                    "dataset_version": "atlas-scenarios-v1", "feature_schema_version": FEATURE_SCHEMA_VERSION,
                    "sklearn_version": sklearn.__version__, "random_seed": seed,
                    "split_strategy": "leave-one-scenario-run-out",
                    "rows": len(samples), "independent_runs": len({s.group for s in samples})})
                metrics = report["tasks"][task].get("models", {}).get(family, {})
                for key in ("macro_f1", "mean_absolute_class_error", "underestimation_rate",
                            "mean_underestimation_magnitude", "precision", "recall", "f1",
                            "pr_auc", "brier_score"):
                    if key in metrics:
                        mlflow.log_metric(key, float(metrics[key]))
                estimator = _estimator(family)
                estimator_params = estimator.named_steps["model"].get_params(deep=False)
                mlflow.log_params({f"model_{key}": str(value)[:450]
                    for key, value in estimator_params.items() if value is not None})
                mlflow.log_dict(manifest, "dataset_manifest.json")
                mlflow.log_dict(report["tasks"][task], "evaluation.json")
                if samples:
                    labels = [sample.label for sample in samples]
                    if family != "majority" and len(set(labels)) < 2:
                        mlflow.log_param("fit_status", "skipped_single_class_dataset")
                        continue
                    estimator.fit(_matrix(samples), labels)
                    model_path = output / task / family / "model.joblib"
                    model_path.parent.mkdir(parents=True, exist_ok=True)
                    joblib.dump(estimator, model_path, compress=3)
                    metadata = _artifact_metadata(task, family, samples, model_path,
                        manifest["feature_config"])
                    metadata_path = model_path.with_name("metadata.json")
                    metadata_path.write_text(json.dumps(metadata, indent=2, sort_keys=True))
                    mlflow.log_artifact(str(model_path), artifact_path="model")
                    mlflow.log_artifact(str(metadata_path), artifact_path="model")
                    report["model_artifacts"].append({**metadata, "path": str(model_path),
                        "mlflow_run_id": run.info.run_id})
    report_path = output / "evaluation.json"
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True))
    return report
