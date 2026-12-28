"""Column expressions shared by the dataset-check states."""

import math

import pyspark.sql.functions as F
from pyspark.sql import Column


def json_key(columns: list[Column]) -> Column:
    """Serializes key values as one JSON object.

    Timestamps are serialized in UTC, so the key doesn't depend on the session time zone.

    Args:
        columns: The key value expressions.

    Returns:
        A string column holding the values as a JSON object with keys *k0*, *k1*, and so on.
    """
    return F.to_json(F.struct(*[c.alias(f"k{i}") for i, c in enumerate(columns)]), {"timeZone": "UTC"})


def null_sketch() -> Column:
    """Returns the *sketch* column of a state item that keeps no sketch.

    Returns:
        A null binary column named *sketch*.
    """
    return F.lit(None).cast("binary").alias("sketch")


def verdict_error_probability_column(distance: Column, band: Column, sigma: Column) -> Column:
    """Computes *verdict_error_probability* on columns.

    Args:
        distance: Distance between the limit and the center of the band.
        band: Half-width of the band of certain error; 0 for none.
        sigma: Standard deviation of the estimate; 0 when it is exact.

    Returns:
        The probability as a double column, with the normal tail accurate to within 7.5e-8.
    """
    return (
        F.when((band > 0) & (distance <= band), F.lit(1.0))
        .when(sigma <= 0, F.lit(0.0))
        .otherwise(_normal_tail((distance - band) / sigma))
    )


def _normal_tail(score: Column) -> Column:
    """Approximates *normal_tail* on a column (Abramowitz and Stegun 26.2.17).

    Args:
        score: A non-negative score column.

    Returns:
        The probability that a standard normal variable exceeds *score*, to within 7.5e-8.
    """
    ratio = 1 / (1 + 0.2316419 * score)
    poly = ratio * (
        0.319381530 + ratio * (-0.356563782 + ratio * (1.781477937 + ratio * (-1.821255978 + ratio * 1.330274429)))
    )
    return F.exp(-score * score / 2) / math.sqrt(2 * math.pi) * poly
