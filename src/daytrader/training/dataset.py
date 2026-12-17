from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal

import torch
from torch.utils.data import Dataset

from daytrader.training.features import MboFeatureRow


@dataclass(frozen=True)
class CausalSample:
    inputs: tuple[tuple[float, ...], ...]
    target: float
    decision_index: int
    target_index: int


@dataclass(frozen=True)
class CausalDataSplits:
    train: tuple[CausalSample, ...]
    validation: tuple[CausalSample, ...]
    test: tuple[CausalSample, ...]
    feature_mean: tuple[float, ...]
    feature_scale: tuple[float, ...]


def _partition_samples(
    rows: list[MboFeatureRow],
    *,
    start: int,
    end: int,
    sequence_length: int,
    horizon: int,
    cap: int | None,
) -> tuple[CausalSample, ...]:
    samples = []
    first_decision = max(start, sequence_length - 1)
    last_decision = end - horizon - 1
    for decision_index in range(first_decision, last_decision + 1):
        target_index = decision_index + horizon
        current_mid = rows[decision_index].midprice
        future_mid = rows[target_index].midprice
        if current_mid is None or future_mid is None:
            continue
        inputs = tuple(
            row.features for row in rows[decision_index - sequence_length + 1 : decision_index + 1]
        )
        target = float((future_mid - current_mid) / Decimal("0.25"))
        samples.append(CausalSample(inputs, target, decision_index, target_index))
        if cap is not None and len(samples) >= cap:
            break
    return tuple(samples)


def _normalization(
    samples: Iterable[CausalSample], feature_count: int
) -> tuple[tuple[float, ...], tuple[float, ...]]:
    count = 0
    sums = [0.0] * feature_count
    squared = [0.0] * feature_count
    for sample in samples:
        for features in sample.inputs:
            count += 1
            for index, value in enumerate(features):
                sums[index] += value
                squared[index] += value * value
    if count == 0:
        raise ValueError("training partition has no feature rows")
    mean = tuple(value / count for value in sums)
    scale = tuple(
        max(1e-6, math.sqrt(max(0.0, squared[index] / count - mean[index] * mean[index])))
        if mean[index] != 0 or squared[index] != 0
        else 1.0
        for index in range(feature_count)
    )
    return mean, scale


def prepare_causal_samples(
    rows: list[MboFeatureRow],
    *,
    sequence_length: int,
    horizon: int,
    train_fraction: float = 0.7,
    validation_fraction: float = 0.15,
    max_samples_per_split: int | None = None,
) -> CausalDataSplits:
    if sequence_length <= 0 or horizon <= 0:
        raise ValueError("sequence_length and horizon must be positive")
    if not 0 < train_fraction < 1 or not 0 <= validation_fraction < 1:
        raise ValueError("train and validation fractions must be within [0, 1)")
    if train_fraction + validation_fraction > 1:
        raise ValueError("train and validation fractions cannot exceed one")
    if max_samples_per_split is not None and max_samples_per_split <= 0:
        raise ValueError("max_samples_per_split must be positive")
    if not rows:
        raise ValueError("causal dataset requires feature rows")
    feature_count = len(rows[0].features)
    if feature_count == 0 or any(len(row.features) != feature_count for row in rows):
        raise ValueError("feature rows must have a consistent nonzero dimension")
    if any(
        current.ts_recv_ns < previous.ts_recv_ns for previous, current in zip(rows, rows[1:], strict=False)
    ):
        raise ValueError("feature rows must remain in causal ts_recv order")

    train_end = int(len(rows) * train_fraction)
    validation_end = train_end + int(len(rows) * validation_fraction)
    train = _partition_samples(
        rows,
        start=0,
        end=train_end,
        sequence_length=sequence_length,
        horizon=horizon,
        cap=max_samples_per_split,
    )
    validation = _partition_samples(
        rows,
        start=train_end,
        end=validation_end,
        sequence_length=sequence_length,
        horizon=horizon,
        cap=max_samples_per_split,
    )
    test = _partition_samples(
        rows,
        start=validation_end,
        end=len(rows),
        sequence_length=sequence_length,
        horizon=horizon,
        cap=max_samples_per_split,
    )
    if not train:
        raise ValueError("training partition has no causal samples")
    mean, scale = _normalization(train, feature_count)
    return CausalDataSplits(train, validation, test, mean, scale)


class CausalTorchDataset(Dataset):
    def __init__(
        self,
        samples: tuple[CausalSample, ...],
        feature_mean: tuple[float, ...],
        feature_scale: tuple[float, ...],
    ) -> None:
        if not samples:
            raise ValueError("a torch dataset requires at least one sample")
        feature_count = len(samples[0].inputs[0])
        if len(feature_mean) != feature_count or len(feature_scale) != feature_count:
            raise ValueError("normalization dimension does not match sample features")
        self.inputs = torch.tensor(
            [
                [
                    [
                        (value - feature_mean[index]) / feature_scale[index]
                        for index, value in enumerate(features)
                    ]
                    for features in sample.inputs
                ]
                for sample in samples
            ],
            dtype=torch.float32,
        )
        self.targets = torch.tensor([sample.target for sample in samples], dtype=torch.float32)

    def __len__(self) -> int:
        return len(self.targets)

    def __getitem__(self, index: int) -> tuple[torch.Tensor, torch.Tensor]:
        return self.inputs[index], self.targets[index]
