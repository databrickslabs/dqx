"""Unit tests for the MLflow anomaly model registry.

``mlflow.sklearn`` is imported explicitly (and patched through that name), and that import is load-bearing rather than tidiness. On
MLflow 3 ``mlflow.sklearn`` is a ``LazyLoader`` until something touches it, and patching an attribute on
the loader materialises the real module underneath, so the patch lands on the loader while the code under
test reads the freshly materialised module and calls the real ``log_model`` -- which then tries to reach
a tracking server. Importing the submodule first means the patch target and the call target are the same
object.
"""

from types import SimpleNamespace

import mlflow.sklearn as mlflow_sklearn

from databricks.labs.dqx.anomaly.mlflow_registry import (
    SKLEARN_SERIALIZATION_FORMAT,
    log_sklearn_model,
)


class _DummyModel:
    def predict(self, _data):
        return [0]


class _DummySignature:
    inputs = None
    outputs = None


def test_log_sklearn_model_forwards_name_and_serialization_format(monkeypatch):
    captured = {}

    def fake_log_model(*, sk_model, name, registered_model_name, signature, serialization_format):
        captured["kwargs"] = {
            "sk_model": sk_model,
            "name": name,
            "registered_model_name": registered_model_name,
            "signature": signature,
            "serialization_format": serialization_format,
        }
        return SimpleNamespace(registered_model_version="1")

    monkeypatch.setattr(mlflow_sklearn, "log_model", fake_log_model)

    info = log_sklearn_model(
        model=_DummyModel(),
        model_name="catalog.schema.model",
        signature=_DummySignature(),
    )

    assert info.registered_model_version == "1"
    assert captured["kwargs"]["name"] == "model"
    assert captured["kwargs"]["registered_model_name"] == "catalog.schema.model"
    # Named rather than defaulted: MLflow 3 validates a saved sklearn model against skops'
    # trusted types and refuses MahalanobisDetector, which is DQX's own class, so omitting this
    # breaks profile="correlation" at registration while every other test still passes.
    assert captured["kwargs"]["serialization_format"] == SKLEARN_SERIALIZATION_FORMAT


def test_log_sklearn_model_falls_back_to_artifact_path_on_an_older_runtime(monkeypatch):
    """The branch #1536 removed, restored with a test so it is not removed again on the same reasoning.

    It was taken for obsolete scaffolding because *pyproject.toml* floors mlflow at 3.13.0, and CI then
    failed two workspace tests with ``TypeError: log_model() got an unexpected keyword argument 'name'``.
    The floor governs where DQX is installed; training runs on a Databricks cluster and uses the MLflow that
    runtime bundles. A fake without ``name`` in its signature is how a unit test can stand in for that
    runtime at all -- nothing in the local environment reproduces it.
    """
    captured = {}

    def fake_log_model(*, sk_model, artifact_path, registered_model_name, signature, serialization_format):
        captured["kwargs"] = {
            "sk_model": sk_model,
            "artifact_path": artifact_path,
            "registered_model_name": registered_model_name,
            "signature": signature,
            "serialization_format": serialization_format,
        }
        return SimpleNamespace(registered_model_version="2")

    monkeypatch.setattr(mlflow_sklearn, "log_model", fake_log_model)

    info = log_sklearn_model(
        model=_DummyModel(),
        model_name="catalog.schema.model",
        signature=_DummySignature(),
    )

    assert info.registered_model_version == "2"
    assert captured["kwargs"]["artifact_path"] == "model"
    assert captured["kwargs"]["registered_model_name"] == "catalog.schema.model"
    assert captured["kwargs"]["serialization_format"] == SKLEARN_SERIALIZATION_FORMAT
