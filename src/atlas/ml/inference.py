"""Bounded advisory inference with strict schema checks and safe degradation."""
from __future__ import annotations

import hashlib
import json
import sklearn
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy.orm import Session
from atlas.metrics import investigation_metrics
from atlas.telemetry import traced

from atlas.ml import FEATURE_SCHEMA_VERSION
from atlas.ml.features import FEATURE_NAMES, validate_features
from atlas.persistence.models import ModelPredictionRecord


@dataclass(frozen=True)
class Prediction:
    status: str
    task: str
    model_version: str | None
    feature_schema_version: str
    predicted_at: datetime
    observation_start: datetime
    observation_end: datetime
    prediction: str | None
    probabilities: dict[str, float] | None
    reason: str | None = None


class ModelLoader:
    """Loads one trusted local artifact on demand; caller controls its lifetime."""
    def __init__(self, artifact_dir: str | Path, task: str, family: str = "logistic_regression",
                 *, lookback_seconds: int = 300, cadence_seconds: int = 30):
        self.artifact_path = Path(artifact_dir) / task / family / "model.joblib"
        self.metadata_path = self.artifact_path.with_name("metadata.json")
        self.task, self.family = task, family
        self.feature_config = {"lookback_seconds": lookback_seconds,
            "telemetry_cadence_seconds": cadence_seconds}
        self._model = None
        self._metadata: dict[str, Any] | None = None

    def load(self):
        if self._model is not None:
            return self._model, self._metadata
        if not self.artifact_path.is_file() or not self.metadata_path.is_file():
            raise FileNotFoundError("model artifact or metadata is missing")
        metadata = json.loads(self.metadata_path.read_text())
        if metadata.get("task") != self.task:
            raise ValueError("artifact task does not match requested task")
        if metadata.get("feature_schema_version") != FEATURE_SCHEMA_VERSION:
            raise ValueError("artifact feature schema is incompatible")
        if metadata.get("feature_names") != list(FEATURE_NAMES):
            raise ValueError("artifact feature names do not match the current schema")
        if metadata.get("sklearn_version") != sklearn.__version__:
            raise ValueError("artifact scikit-learn version is incompatible")
        if metadata.get("feature_config") != self.feature_config:
            raise ValueError("artifact feature configuration is incompatible")
        digest = hashlib.sha256(self.artifact_path.read_bytes()).hexdigest()
        if digest != metadata.get("artifact_sha256"):
            raise ValueError("artifact checksum does not match metadata")
        if not metadata.get("validated_for_inference", False):
            raise RuntimeError("model has no validated selection; predictions are disabled")
        import joblib
        self._model = joblib.load(self.artifact_path)
        self._metadata = metadata
        return self._model, metadata


@traced("ml.predict", "atlas.ml")
def predict(loader: ModelLoader, features: dict[str, object], *,
            prediction_at: datetime, observation_start: datetime,
            observation_end: datetime) -> Prediction:
    if prediction_at.tzinfo is None or observation_start.tzinfo is None or observation_end.tzinfo is None:
        raise ValueError("prediction timestamps must be timezone-aware")
    now = prediction_at.astimezone(timezone.utc)
    start, end = observation_start.astimezone(timezone.utc), observation_end.astimezone(timezone.utc)
    if start > end or end > now:
        raise ValueError("observation window must end no later than prediction time")
    investigation_metrics.increment("atlas_ml_inference_total")
    try:
        validate_features(features)
        if all(float(features[f"{metric}_count"]) == 0 for metric in
               ("availability_pct", "cpu_pct", "error_rate", "latency_ms", "queue_depth", "request_rate")):
            investigation_metrics.increment("atlas_ml_degraded_total")
            return Prediction("degraded", loader.task, None, FEATURE_SCHEMA_VERSION, now,
                start, end, None, None, "no telemetry in the observation window")
        if all(float(features[f"{metric}_age_seconds"]) > 90 for metric in
               ("availability_pct", "cpu_pct", "error_rate", "latency_ms", "queue_depth", "request_rate")):
            investigation_metrics.increment("atlas_ml_degraded_total")
            return Prediction("degraded", loader.task, None, FEATURE_SCHEMA_VERSION, now,
                start, end, None, None, "all telemetry is older than the 90-second freshness limit")
        model, metadata = loader.load()
        vector = [[features[name] for name in FEATURE_NAMES]]
        label = str(model.predict(vector)[0])
        probabilities = None
        if hasattr(model, "predict_proba"):
            raw = model.predict_proba(vector)[0]
            probabilities = {str(name): float(probability)
                for name, probability in zip(model.classes_, raw)}
        investigation_metrics.increment("atlas_ml_predictions_total")
        return Prediction("ok", loader.task, metadata["model_version"], FEATURE_SCHEMA_VERSION,
            now, start, end, label, probabilities)
    except Exception as exc:
        # Inference is optional. Any artifact/runtime fault degrades to unavailable;
        # it must never be interpreted as a confident negative or default class.
        investigation_metrics.increment("atlas_ml_prediction_failures_total")
        return Prediction("unavailable", loader.task, None, FEATURE_SCHEMA_VERSION, now,
            start, end, None, None, f"{type(exc).__name__}: {str(exc)[:240]}")


def persist_prediction(session: Session, result: Prediction, features: dict[str, object]) -> ModelPredictionRecord:
    """Idempotently retain a compact feature hash and advisory output, not raw input."""
    encoded = json.dumps(features, sort_keys=True, separators=(",", ":"), allow_nan=False)
    feature_hash = hashlib.sha256(encoded.encode()).hexdigest()
    identity = (f"{result.task}:{result.model_version}:{result.feature_schema_version}:"
                f"{result.observation_start.isoformat()}:{result.observation_end.isoformat()}:{feature_hash}")
    prediction_id = uuid5(NAMESPACE_URL, "atlas:prediction:" + identity)
    existing = session.get(ModelPredictionRecord, prediction_id)
    if existing:
        return existing
    row = ModelPredictionRecord(prediction_id=prediction_id, task=result.task,
        model_version=result.model_version or "unavailable", feature_schema_version=result.feature_schema_version,
        predicted_at=result.predicted_at, observation_start=result.observation_start,
        observation_end=result.observation_end, feature_hash=feature_hash,
        output_json={"status": result.status, "prediction": result.prediction,
            "probabilities": result.probabilities, "reason": result.reason})
    session.add(row)
    session.flush()
    return row
