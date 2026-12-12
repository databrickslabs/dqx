"""Backward-compatible import path for *SecretResolver*, which now lives in *databricks.labs.dqx.secrets*."""

from databricks.labs.dqx.secrets import SecretResolver

__all__ = ["SecretResolver"]
