from __future__ import annotations

import argparse
import time
from pathlib import Path

from daytrader.execution import canonical_json
from daytrader.training.dataset import CausalTorchDataset, prepare_causal_samples
from daytrader.training.features import MBO_FEATURE_COUNT, iter_mbo_feature_rows
from daytrader.training.model import OrderflowTransformer, OrderflowTransformerConfig
from daytrader.training.train import TrainingConfig, evaluate_model, train_model


def run_smoke(
    path: Path | str,
    *,
    symbol: str = "MNQM5",
    max_events: int = 100_000,
    data_batch_size: int = 100_000,
    sequence_length: int = 16,
    horizon: int = 16,
    max_samples_per_split: int = 2048,
    epochs: int = 5,
    batch_size: int = 64,
    learning_rate: float = 0.001,
    device: str = "cpu",
    seed: int = 42,
) -> dict[str, object]:
    started = time.perf_counter()
    rows = list(
        iter_mbo_feature_rows(
            path,
            symbol=symbol,
            batch_size=data_batch_size,
            max_events=max_events,
        )
    )
    splits = prepare_causal_samples(
        rows,
        sequence_length=sequence_length,
        horizon=horizon,
        max_samples_per_split=max_samples_per_split,
    )
    if not splits.validation or not splits.test:
        raise ValueError("smoke run requires nonempty validation and test partitions")
    train_dataset = CausalTorchDataset(splits.train, splits.feature_mean, splits.feature_scale)
    validation_dataset = CausalTorchDataset(splits.validation, splits.feature_mean, splits.feature_scale)
    test_dataset = CausalTorchDataset(splits.test, splits.feature_mean, splits.feature_scale)
    model = OrderflowTransformer(
        OrderflowTransformerConfig(
            feature_count=MBO_FEATURE_COUNT,
            max_sequence_length=sequence_length,
        )
    )
    config = TrainingConfig(
        epochs=epochs,
        batch_size=batch_size,
        learning_rate=learning_rate,
        device=device,
        seed=seed,
    )
    result = train_model(model, train_dataset, config, validation_dataset)
    test_loss = evaluate_model(model, test_dataset, config)
    return {
        "status": "training_smoke_complete",
        "symbol": symbol,
        "feature_rows": len(rows),
        "sample_counts": {
            "train": len(splits.train),
            "validation": len(splits.validation),
            "test": len(splits.test),
        },
        "feature_count": MBO_FEATURE_COUNT,
        "sequence_length": sequence_length,
        "horizon_events": horizon,
        "target": "midpoint_change_ticks",
        "normalization": "training_partition_only",
        "model_parameters": sum(parameter.numel() for parameter in model.parameters()),
        "initial_train_loss": result.history[0].train_loss,
        "final_train_loss": result.history[-1].train_loss,
        "final_validation_loss": result.history[-1].validation_loss,
        "test_loss": test_loss,
        "device": device,
        "elapsed_seconds": time.perf_counter() - started,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Train a tiny transformer on causal MNQ MBO features.")
    parser.add_argument("path", type=Path)
    parser.add_argument("--symbol", default="MNQM5")
    parser.add_argument("--max-events", type=int, default=100_000)
    parser.add_argument("--data-batch-size", type=int, default=100_000)
    parser.add_argument("--sequence-length", type=int, default=16)
    parser.add_argument("--horizon", type=int, default=16)
    parser.add_argument("--max-samples-per-split", type=int, default=2048)
    parser.add_argument("--epochs", type=int, default=5)
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--learning-rate", type=float, default=0.001)
    parser.add_argument("--device", default="cpu")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    report = run_smoke(
        args.path,
        symbol=args.symbol,
        max_events=args.max_events,
        data_batch_size=args.data_batch_size,
        sequence_length=args.sequence_length,
        horizon=args.horizon,
        max_samples_per_split=args.max_samples_per_split,
        epochs=args.epochs,
        batch_size=args.batch_size,
        learning_rate=args.learning_rate,
        device=args.device,
        seed=args.seed,
    )
    print(canonical_json(report))


if __name__ == "__main__":
    main()
