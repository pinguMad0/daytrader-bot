from __future__ import annotations

from decimal import Decimal

import pytest

from daytrader.training.dataset import prepare_causal_samples
from daytrader.training.features import MboFeatureRow


def rows(count: int = 30) -> list[MboFeatureRow]:
    return [
        MboFeatureRow(
            ts_recv_ns=index,
            features=(float(index), 0.0, 0.0),
            midprice=Decimal("100") + Decimal(index) * Decimal("0.25"),
        )
        for index in range(count)
    ]


def test_causal_samples_use_only_past_windows_and_chronological_partitions() -> None:
    splits = prepare_causal_samples(
        rows(),
        sequence_length=4,
        horizon=2,
        train_fraction=0.6,
        validation_fraction=0.2,
    )

    assert len(splits.train) == 13
    assert len(splits.validation) == 4
    assert len(splits.test) == 4
    for sample in (*splits.train, *splits.validation, *splits.test):
        assert len(sample.inputs) == 4
        assert sample.target_index == sample.decision_index + 2
        assert sample.inputs[-1][0] == float(sample.decision_index)
        assert sample.target == 2.0
    assert splits.train[0].decision_index == 3
    assert splits.train[-1].target_index == 17
    assert splits.validation[0].decision_index >= 18
    assert splits.validation[-1].target_index < 24
    assert splits.test[0].decision_index >= 24
    assert splits.test[-1].target_index == 29


def test_normalization_is_fit_only_on_training_inputs() -> None:
    splits = prepare_causal_samples(
        rows(),
        sequence_length=4,
        horizon=2,
        train_fraction=0.6,
        validation_fraction=0.2,
    )

    assert splits.feature_mean == pytest.approx((7.5, 0.0, 0.0))
    assert splits.feature_scale[0] == pytest.approx(3.905124837953327)
    assert splits.feature_scale[1:] == (1.0, 1.0)


def test_missing_midprice_cannot_create_a_label() -> None:
    source = rows(10)
    source[7] = MboFeatureRow(7, source[7].features, None)

    splits = prepare_causal_samples(source, sequence_length=3, horizon=2)

    for sample in (*splits.train, *splits.validation, *splits.test):
        assert sample.decision_index != 7
        assert sample.target_index != 7


def test_partition_cap_is_applied_independently() -> None:
    splits = prepare_causal_samples(
        rows(40),
        sequence_length=3,
        horizon=2,
        max_samples_per_split=2,
    )

    assert len(splits.train) == 2
    assert len(splits.validation) == 2
    assert len(splits.test) == 2
