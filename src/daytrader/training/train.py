from __future__ import annotations

from dataclasses import dataclass

import torch
from torch.utils.data import DataLoader

from daytrader.training.dataset import CausalTorchDataset
from daytrader.training.model import OrderflowTransformer


@dataclass(frozen=True)
class TrainingConfig:
    epochs: int = 10
    batch_size: int = 32
    learning_rate: float = 0.001
    weight_decay: float = 0.0
    gradient_clip: float = 1.0
    seed: int = 42
    device: str = "cpu"

    def __post_init__(self) -> None:
        if self.epochs <= 0 or self.batch_size <= 0:
            raise ValueError("epochs and batch size must be positive")
        if self.learning_rate <= 0 or self.weight_decay < 0 or self.gradient_clip <= 0:
            raise ValueError(
                "learning rate and gradient clip must be positive; weight decay cannot be negative"
            )


@dataclass(frozen=True)
class EpochMetrics:
    epoch: int
    train_loss: float
    validation_loss: float | None


@dataclass(frozen=True)
class TrainingResult:
    history: tuple[EpochMetrics, ...]


def _evaluate(model: OrderflowTransformer, loader: DataLoader, device: torch.device) -> float:
    model.eval()
    total_loss = 0.0
    count = 0
    with torch.no_grad():
        for inputs, targets in loader:
            inputs = inputs.to(device)
            targets = targets.to(device)
            loss = torch.nn.functional.mse_loss(model(inputs), targets)
            total_loss += loss.item() * inputs.shape[0]
            count += inputs.shape[0]
    return total_loss / count


def train_model(
    model: OrderflowTransformer,
    train_dataset: CausalTorchDataset,
    config: TrainingConfig,
    validation_dataset: CausalTorchDataset | None = None,
) -> TrainingResult:
    if config.device.startswith("cuda") and not torch.cuda.is_available():
        raise ValueError("CUDA training was requested but is unavailable")
    torch.manual_seed(config.seed)
    device = torch.device(config.device)
    model.to(device)
    generator = torch.Generator()
    generator.manual_seed(config.seed)
    train_loader = DataLoader(train_dataset, batch_size=config.batch_size, shuffle=True, generator=generator)
    validation_loader = (
        DataLoader(validation_dataset, batch_size=config.batch_size, shuffle=False)
        if validation_dataset is not None
        else None
    )
    optimizer = torch.optim.AdamW(
        model.parameters(),
        lr=config.learning_rate,
        weight_decay=config.weight_decay,
    )
    history = []
    for epoch in range(1, config.epochs + 1):
        model.train()
        total_loss = 0.0
        count = 0
        for inputs, targets in train_loader:
            inputs = inputs.to(device)
            targets = targets.to(device)
            optimizer.zero_grad(set_to_none=True)
            loss = torch.nn.functional.mse_loss(model(inputs), targets)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), config.gradient_clip)
            optimizer.step()
            total_loss += loss.item() * inputs.shape[0]
            count += inputs.shape[0]
        validation_loss = (
            _evaluate(model, validation_loader, device) if validation_loader is not None else None
        )
        history.append(EpochMetrics(epoch, total_loss / count, validation_loss))
    return TrainingResult(tuple(history))


def evaluate_model(
    model: OrderflowTransformer,
    dataset: CausalTorchDataset,
    config: TrainingConfig,
) -> float:
    if config.device.startswith("cuda") and not torch.cuda.is_available():
        raise ValueError("CUDA evaluation was requested but is unavailable")
    device = torch.device(config.device)
    model.to(device)
    loader = DataLoader(dataset, batch_size=config.batch_size, shuffle=False)
    return _evaluate(model, loader, device)
