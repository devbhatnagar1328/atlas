from datetime import timedelta, datetime, timezone
import hashlib
import json
import joblib
import sklearn

from atlas.ml import FEATURE_SCHEMA_VERSION
from atlas.ml.dataset import Sample, build_datasets
from atlas.ml.features import FEATURE_NAMES, extract_features, validate_features
from atlas.ml.inference import ModelLoader, persist_prediction, predict
from atlas.ml.training import _estimator, _grouped_predictions, _matrix, risk_metrics
from atlas.scenarios import get_scenario
from atlas.simulator import simulate_scenario


def test_feature_schema_is_deterministic_and_excludes_current_future_values():
    scenario = get_scenario("resource-saturation-checkout")
    events = simulate_scenario(scenario)
    timestamp = events[0].occurred_at + timedelta(seconds=180)
    original = extract_features(events, "checkout", timestamp)
    repeated = extract_features(events, "checkout", timestamp)
    altered = [event.model_copy(update={"payload": event.payload.model_copy(update={"value": 999999.})})
               if event.occurred_at >= timestamp and hasattr(event.payload, "value") else event
               for event in events]
    no_future = extract_features(altered, "checkout", timestamp)
    assert original == repeated == no_future
    assert tuple(original) == FEATURE_NAMES
    assert "scenario_id" not in FEATURE_NAMES and "seed" not in FEATURE_NAMES
    assert FEATURE_SCHEMA_VERSION == "atlas.telemetry.v1"
    validate_features(original)


def test_dataset_labels_are_offline_run_grouped_and_risk_windows_are_censored():
    bundle = build_datasets()
    assert len(bundle.scenario_manifest) == 5
    assert len(bundle.classification) == 20
    assert len(bundle.severity) == 20
    assert len({row.group for row in bundle.classification}) == 5
    assert len(bundle.failure_risk) == 0
    assert bundle.failure_risk_censored > 0
    assert {row.label for row in bundle.classification} == {
        "deployment_regression", "dependency_failure", "resource_saturation",
        "traffic_spike", "queue_backlog_failure"}


def test_grouped_validation_never_splits_one_scenario_run():
    bundle = build_datasets()
    report, folds, _pairs = _grouped_predictions(bundle.classification,
        "logistic_regression", ("deployment_regression", "dependency_failure",
        "resource_saturation", "traffic_spike", "queue_backlog_failure"))
    assert report["n_samples"] == 20
    assert len(folds) == 5
    for fold in folds:
        assert set(fold["train_groups"]).isdisjoint(fold["test_groups"])
        assert len(fold["test_groups"]) == 1
        held_out_class = next(row.label for row in bundle.classification
                              if row.group in fold["test_groups"])
        assert held_out_class not in fold["training_classes"]


def test_missing_training_class_uses_explicit_constant_fold_fallback():
    from datetime import datetime, timezone
    features = {name: 0. for name in FEATURE_NAMES}
    samples = tuple(Sample(features, "sev2", group, group, 1,
        datetime(2025, 1, 1, tzinfo=timezone.utc)) for group in ("run-a", "run-b"))
    report, folds, _ = _grouped_predictions(samples, "logistic_regression",
        ("sev1", "sev2", "sev3", "sev4"))
    assert report["constant_fallback_folds"] == 2
    assert all(fold["constant_fallback"] for fold in folds)


def test_random_forest_training_is_reproducible():
    bundle = build_datasets()
    samples = bundle.severity
    x, y = _matrix(samples), [sample.label for sample in samples]
    first, second = _estimator("random_forest"), _estimator("random_forest")
    first.fit(x, y)
    second.fit(x, y)
    assert list(first.predict(x)) == list(second.predict(x))


def test_risk_metrics_include_probability_quality_and_calibration():
    metrics = risk_metrics([0, 0, 1, 1], [.1, .3, .7, .9])
    assert metrics["brier_score"] < .1
    assert metrics["pr_auc"] is not None
    assert metrics["f1"] == 1
    assert metrics["calibration_bins"]
    single_class = risk_metrics([0, 0], [.1, .2])
    assert single_class["pr_auc"] is None


def test_inference_is_unavailable_without_validated_artifact(tmp_path):
    events = simulate_scenario(get_scenario("queue-backlog-notifications"))
    now = events[84].occurred_at
    features = extract_features(events, "notifications", now)
    loader = ModelLoader(tmp_path, "incident_classification")
    result = predict(loader, features, prediction_at=now,
        observation_start=now-timedelta(minutes=5), observation_end=now)
    assert result.status == "unavailable"
    assert result.prediction is None


def test_inference_degrades_when_all_series_are_stale(tmp_path):
    events = simulate_scenario(get_scenario("queue-backlog-notifications"))
    now = events[0].occurred_at + timedelta(seconds=120)
    features = extract_features(events[:42], "notifications", now)
    result = predict(ModelLoader(tmp_path, "incident_classification"), features,
        prediction_at=now, observation_start=now-timedelta(minutes=5), observation_end=now)
    assert result.status == "degraded"
    assert "90-second" in result.reason


def test_inference_rejects_incompatible_schema(tmp_path):
    events = simulate_scenario(get_scenario("queue-backlog-notifications"))
    now = events[84].occurred_at
    features = extract_features(events, "notifications", now)
    artifact = tmp_path / "incident_classification" / "logistic_regression"
    artifact.mkdir(parents=True)
    model_path = artifact / "model.joblib"
    model_path.write_bytes(b"untrusted placeholder")
    (artifact / "metadata.json").write_text(json.dumps({
        "task": "incident_classification", "feature_schema_version": "obsolete",
        "feature_names": list(FEATURE_NAMES), "artifact_sha256": hashlib.sha256(model_path.read_bytes()).hexdigest(),
        "sklearn_version": sklearn.__version__,
        "feature_config": {"lookback_seconds": 300, "telemetry_cadence_seconds": 30},
        "validated_for_inference": True}))
    result = predict(ModelLoader(tmp_path, "incident_classification"), features,
        prediction_at=now, observation_start=now-timedelta(minutes=5), observation_end=now)
    assert result.status == "unavailable"
    assert "incompatible" in result.reason


def test_compatible_artifact_load_and_prediction(tmp_path):
    from atlas.ml import FEATURE_SCHEMA_VERSION
    events = simulate_scenario(get_scenario("queue-backlog-notifications"))
    bundle = build_datasets()
    samples = bundle.severity
    model = _estimator("logistic_regression")
    model.fit(_matrix(samples), [sample.label for sample in samples])
    artifact = tmp_path / "severity_prediction" / "logistic_regression"
    artifact.mkdir(parents=True)
    model_path = artifact / "model.joblib"
    joblib.dump(model, model_path)
    now = events[84].occurred_at
    features = extract_features(events, "notifications", now)
    (artifact / "metadata.json").write_text(json.dumps({"task": "severity_prediction",
        "feature_schema_version": FEATURE_SCHEMA_VERSION, "feature_names": list(FEATURE_NAMES),
        "sklearn_version": sklearn.__version__, "validated_for_inference": True,
        "feature_config": {"lookback_seconds": 300, "telemetry_cadence_seconds": 30},
        "artifact_sha256": hashlib.sha256(model_path.read_bytes()).hexdigest(),
        "model_version": "test-model"}))
    result = predict(ModelLoader(tmp_path, "severity_prediction"), features,
        prediction_at=now, observation_start=now-timedelta(minutes=5), observation_end=now)
    assert result.status == "ok"
    assert result.prediction in {"sev1", "sev2", "sev3"}
    assert result.probabilities


def test_corrupt_artifact_degrades_without_prediction(tmp_path):
    from atlas.ml import FEATURE_SCHEMA_VERSION
    events = simulate_scenario(get_scenario("queue-backlog-notifications"))
    now = events[84].occurred_at
    features = extract_features(events, "notifications", now)
    artifact = tmp_path / "incident_classification" / "logistic_regression"
    artifact.mkdir(parents=True)
    model_path = artifact / "model.joblib"
    model_path.write_bytes(b"not-a-joblib-model")
    (artifact / "metadata.json").write_text(json.dumps({"task": "incident_classification",
        "feature_schema_version": FEATURE_SCHEMA_VERSION, "feature_names": list(FEATURE_NAMES),
        "sklearn_version": sklearn.__version__, "validated_for_inference": True,
        "feature_config": {"lookback_seconds": 300, "telemetry_cadence_seconds": 30},
        "artifact_sha256": hashlib.sha256(model_path.read_bytes()).hexdigest(),
        "model_version": "corrupt"}))
    result = predict(ModelLoader(tmp_path, "incident_classification"), features,
        prediction_at=now, observation_start=now-timedelta(minutes=5), observation_end=now)
    assert result.status == "unavailable"
    assert result.prediction is None


def test_inference_rejects_feature_window_mismatch(tmp_path):
    from atlas.ml import FEATURE_SCHEMA_VERSION
    events = simulate_scenario(get_scenario("queue-backlog-notifications"))
    now = events[84].occurred_at
    features = extract_features(events, "notifications", now)
    artifact = tmp_path / "incident_classification" / "logistic_regression"
    artifact.mkdir(parents=True)
    model_path = artifact / "model.joblib"
    model_path.write_bytes(b"placeholder")
    (artifact / "metadata.json").write_text(json.dumps({"task": "incident_classification",
        "feature_schema_version": FEATURE_SCHEMA_VERSION, "feature_names": list(FEATURE_NAMES),
        "sklearn_version": sklearn.__version__, "validated_for_inference": True,
        "feature_config": {"lookback_seconds": 600, "telemetry_cadence_seconds": 30},
        "artifact_sha256": hashlib.sha256(model_path.read_bytes()).hexdigest()}))
    result = predict(ModelLoader(tmp_path, "incident_classification"), features,
        prediction_at=now, observation_start=now-timedelta(minutes=5), observation_end=now)
    assert result.status == "unavailable"
    assert "configuration" in result.reason


def test_prediction_persistence_is_idempotent_and_compact(database):
    _engine, sessions = database
    from atlas.ml.inference import Prediction
    from datetime import datetime, timezone
    at = datetime(2025, 1, 1, tzinfo=timezone.utc)
    prediction = Prediction("unavailable", "incident_classification", None,
        FEATURE_SCHEMA_VERSION, at, at-timedelta(minutes=5), at, None, None, "no model")
    features = {name: 0. for name in FEATURE_NAMES}
    with sessions() as session:
        first = persist_prediction(session, prediction, features)
        second = persist_prediction(session, prediction, features)
        assert first.prediction_id == second.prediction_id
        assert first.feature_hash
        assert "feature values" not in first.output_json
