from __future__ import annotations

from dataclasses import dataclass

import torch
from torch import nn


@dataclass(frozen=True)
class OrderflowTransformerConfig:
    feature_count: int = 18
    d_model: int = 32
    nhead: int = 4
    num_layers: int = 2
    dim_feedforward: int = 64
    dropout: float = 0.0
    max_sequence_length: int = 64

    def __post_init__(self) -> None:
        if self.feature_count <= 0 or self.d_model <= 0 or self.nhead <= 0:
            raise ValueError("feature count, model width, and attention heads must be positive")
        if self.d_model % self.nhead != 0:
            raise ValueError("model width must be divisible by attention heads")
        if self.num_layers <= 0 or self.dim_feedforward <= 0 or self.max_sequence_length <= 0:
            raise ValueError("layer, feedforward, and sequence dimensions must be positive")
        if not 0 <= self.dropout < 1:
            raise ValueError("dropout must be in [0, 1)")


class OrderflowTransformer(nn.Module):
    def __init__(self, config: OrderflowTransformerConfig) -> None:
        super().__init__()
        self.config = config
        self.input_projection = nn.Linear(config.feature_count, config.d_model)
        self.position = nn.Parameter(torch.empty(1, config.max_sequence_length, config.d_model))
        nn.init.trunc_normal_(self.position, std=0.02)
        layer = nn.TransformerEncoderLayer(
            d_model=config.d_model,
            nhead=config.nhead,
            dim_feedforward=config.dim_feedforward,
            dropout=config.dropout,
            activation="gelu",
            batch_first=True,
            norm_first=True,
        )
        self.encoder = nn.TransformerEncoder(layer, num_layers=config.num_layers, enable_nested_tensor=False)
        self.output_norm = nn.LayerNorm(config.d_model)
        self.output = nn.Linear(config.d_model, 1)

    def forward(self, inputs: torch.Tensor) -> torch.Tensor:
        if inputs.ndim != 3 or inputs.shape[-1] != self.config.feature_count:
            raise ValueError("inputs must have shape [batch, sequence, feature_count]")
        if inputs.shape[1] > self.config.max_sequence_length:
            raise ValueError("input sequence exceeds the configured maximum")
        hidden = self.input_projection(inputs) + self.position[:, : inputs.shape[1]]
        hidden = self.encoder(hidden)
        return self.output(self.output_norm(hidden[:, -1])).squeeze(-1)
