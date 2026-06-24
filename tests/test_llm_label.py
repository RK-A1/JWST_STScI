"""Unit tests for the LLM label parsing/coercion (no Ollama needed).

These exercise the pure-Python normalization paths so we know the labeler never
crashes a batch and never emits an out-of-enum label, regardless of what the
model returns.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

# llm_label imports the `ollama` client at module load. The parsing logic under
# test doesn't need a running Ollama, but the import must succeed — skip cleanly
# if the package isn't installed (e.g. on a bare host outside the container).
pytest.importorskip("ollama")

from include import llm_label as L  # noqa: E402


def test_coerce_valid():
    out = L._coerce({"label": "nebula", "confidence": 0.9, "reasoning": "gas"})
    assert out == {"label": "nebula", "confidence": 0.9, "reasoning": "gas"}


def test_coerce_unknown_label_becomes_other():
    out = L._coerce({"label": "wormhole", "confidence": 0.5})
    assert out["label"] == "other"


def test_coerce_clamps_and_handles_bad_confidence():
    assert L._coerce({"label": "galaxy", "confidence": 5})["confidence"] == 1.0
    assert L._coerce({"label": "galaxy", "confidence": "x"})["confidence"] == 0.0


def test_fallback_extracts_json_from_text():
    content = 'Sure! {"label": "solar_system", "confidence": 0.7, "reasoning": "Saturn"}'
    out = L._parse_content_fallback(content)
    assert out["label"] == "solar_system"
    assert out["confidence"] == 0.7


def test_fallback_unparseable_is_other():
    out = L._parse_content_fallback("I cannot tell.")
    assert out["label"] == "other"
    assert out["confidence"] == 0.0
