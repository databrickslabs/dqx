"""Probability that a verdict decided from a sketch differs from a full evaluation."""

import math

from databricks.labs.dqx.incremental.sketches import KLL_RANK_ERROR, THETA_NOMINAL_ENTRIES, Z_99


def quantile_error_probability(
    rank: float, target: float, values: int, deleted: int, interpolated: bool, exact: bool
) -> float:
    """Computes *p_wrong* of a quantile verdict decided by a KLL sketch.

    Args:
        rank: The sketch's rank of the limit.
        target: The quantile's rank (0.5 for the median).
        values: Number of values the group has now.
        deleted: Number of values deleted since the sketch was built.
        interpolated: Whether the check interpolates between two values (median and percentile).
        exact: Whether the sketch holds every value (at most *KLL_K* values).

    Returns:
        The probability that the verdict differs from a full evaluation.
    """
    if interpolated and exact and deleted == 0:
        position = (values - 1) * target
        return 1.0 if math.floor(position) < round(rank * values) <= math.ceil(position) else 0.0
    band = (deleted + (2 if interpolated else 0)) / values
    sigma = 0.0 if exact else KLL_RANK_ERROR / Z_99
    return verdict_error_probability(abs(rank - target), band, sigma)


def distinct_count_error_probability(estimate: float, limit: float, deleted: int) -> float:
    """Computes *p_wrong* of a distinct-count verdict decided by a Theta sketch.

    Args:
        estimate: The sketch's distinct-count estimate.
        limit: The check's limit.
        deleted: Number of values deleted since the sketch was built.

    Returns:
        The probability that the verdict differs from a full evaluation.
    """
    sigma = 0.0 if estimate < THETA_NOMINAL_ENTRIES else estimate / math.sqrt(THETA_NOMINAL_ENTRIES)
    return verdict_error_probability(abs(limit - (estimate - deleted / 2)), deleted / 2, sigma)


def verdict_error_probability(distance: float, band: float, sigma: float) -> float:
    """Computes the probability that a verdict decided by an estimate is wrong.

    Args:
        distance: Distance between the limit and the center of the band.
        band: Half-width of the band of certain error; 0 for none.
        sigma: Standard deviation of the estimate; 0 when it is exact.

    Returns:
        1 when the limit lies inside a non-empty band, 0 when *sigma* is 0, otherwise the normal tail of
        (*distance* - *band*) / *sigma*.
    """
    if band > 0 and distance <= band:
        return 1.0
    if sigma <= 0:
        return 0.0
    return normal_tail((distance - band) / sigma)


def normal_tail(score: float) -> float:
    """Computes the probability that a standard normal variable exceeds *score*.

    Args:
        score: Distance from the mean, in standard deviations.

    Returns:
        The upper-tail probability.
    """
    return 0.5 * math.erfc(score / math.sqrt(2))
