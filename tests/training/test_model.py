from __future__ import annotations

from decimal import Decimal

import pytest
import torch

from daytrader.training.dataset import CausalSample, CausalTorchDataset, prepare_causal_samples
from daytrader.training.features import MboFeatureRow
from daytrader.training.model import OrderflowTransformer, OrderflowTransformerConfig
from daytrader.training.train import TrainingConfig, train_model


def tiny_config() -> OrderflowTransformerConfig:
    return OrderflowTransformerConfig(
        feature_count=3,
        d_model=8,
        nhead=2,
        num_layers=1,
        dim_feedforward=16,
        max_sequence_length=4,
    )


def test_transformer_forward_pass_backpropagates_real_gradients() -> None:
    torch.manual_seed(7)
    model = OrderflowTransformer(tiny_config())
    inputs = torch.randn(2, 4, 3)
    target = torch.randn(2)

    predictions = model(inputs)
    loss = torch.nn.functional.mse_loss(predictions, target)
    loss.backward()

    assert predictions.shape == (2,)
    assert any(
        parameter.grad is not None and torch.count_nonzero(parameter.grad) > 0
        for parameter in model.parameters()
    )


def test_torch_dataset_applies_training_normalization() -> None:
    rows = [MboFeatureRow(index, (float(index), 0.0, 0.0), None) for index in range(12)]
    rows = [MboFeatureRow(row.ts_recv_ns, row.features, Decimal(100 + row.ts_recv_ns)) for row in rows]
    splits = prepare_causal_samples(rows, sequence_length=4, horizon=2, train_fraction=0.6)
    dataset = CausalTorchDataset(splits.train, splits.feature_mean, splits.feature_scale)

    inputs, target = dataset[0]

    assert inputs.shape == (4, 3)
    assert target.item() == 8.0
    assert inputs[0, 0].item() == pytest.approx(-splits.feature_mean[0] / splits.feature_scale[0])


def test_training_reduces_loss_on_a_deterministic_tiny_problem() -> None:
    samples = tuple(
        CausalSample(
            inputs=tuple((float(step), float(index % 3), 1.0) for step in range(4)),
            target=3.0,
            decision_index=index,
            target_index=index + 1,
        )
        for index in range(16)
    )
    dataset = CausalTorchDataset(samples, (0.0, 0.0, 0.0), (1.0, 1.0, 1.0))
    torch.manual_seed(7)
    model = OrderflowTransformer(tiny_config())

    result = train_model(
        model,
        dataset,
        TrainingConfig(epochs=30, batch_size=4, learning_rate=0.01, seed=7),
    )

    assert len(result.history) == 30
    assert result.history[-1].train_loss < result.history[0].train_loss
