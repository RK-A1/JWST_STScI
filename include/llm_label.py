"""
Text-only LLM labeling via a self-hosted Gemma model on Ollama.

Adapted from the old project's vlm_classify.py, with three changes:
  - text-only: we classify from title + description, not the image
  - a fixed 5-class enum (no sprawling tag-derived labels)
  - no Langfuse — kept self-contained

Primary path is a tool call. Small Gemma models occasionally return the answer
as plain JSON in message.content instead of a structured tool_call, so there is
a JSON-parsing fallback. Anything unparseable becomes ('other', 0.0) rather than
crashing the batch.
"""

import asyncio
import json
import os
import re

from ollama import AsyncClient

LABELS = ["galaxy", "nebula", "star_or_cluster", "solar_system", "other"]
MODEL = os.environ.get("MODEL", "gemma4:e2b")
MAX_CONCURRENCY = 4

CLASSIFY_TOOL = {
    "type": "function",
    "function": {
        "name": "classify_jwst_image",
        "description": (
            "Classify a JWST image into one canonical astronomical category "
            "based on its title and description."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "label": {"type": "string", "enum": LABELS},
                "confidence": {
                    "type": "number",
                    "description": "Calibrated 0-1 confidence in the label.",
                },
                "reasoning": {
                    "type": "string",
                    "description": "One concise sentence on why this label fits.",
                },
            },
            "required": ["label", "confidence", "reasoning"],
        },
    },
}

SYSTEM_PROMPT = (
    "You are an expert astrophysicist labeling images from the James Webb Space "
    "Telescope using only their title and description text. Choose exactly ONE "
    "canonical category:\n"
    "  galaxy           - a galaxy or group/cluster of galaxies\n"
    "  nebula           - nebulae, supernova remnants, clouds of gas/dust\n"
    "  star_or_cluster  - individual stars, star clusters, stellar nurseries\n"
    "  solar_system     - planets, moons, asteroids, comets (incl. exoplanets)\n"
    "  other            - deep fields, telescope/engineering, or anything else\n\n"
    "Always respond by calling the classify_jwst_image tool."
)


def _coerce(raw: dict) -> dict:
    """Normalize a raw tool/JSON dict into our result shape, clamped to the enum."""
    label = str(raw.get("label", "other")).strip()
    if label not in LABELS:
        label = "other"
    try:
        confidence = float(raw.get("confidence", 0.0))
    except (TypeError, ValueError):
        confidence = 0.0
    confidence = max(0.0, min(1.0, confidence))
    return {
        "label": label,
        "confidence": confidence,
        "reasoning": str(raw.get("reasoning", "")),
    }


def _parse_content_fallback(content: str) -> dict:
    """Extract a JSON object from free text when no tool_call was returned."""
    if content:
        match = re.search(r"\{.*\}", content, re.DOTALL)
        if match:
            try:
                return _coerce(json.loads(match.group(0)))
            except json.JSONDecodeError:
                pass
    return {"label": "other", "confidence": 0.0, "reasoning": "unparseable model output"}


async def classify_text(client: AsyncClient, title: str, description: str) -> dict:
    """Classify one photo from its text. Never raises on model-output shape."""
    user_msg = f"Title: {title or '(none)'}\n\nDescription:\n{description or '(none)'}"
    response = await client.chat(
        model=MODEL,
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": user_msg},
        ],
        tools=[CLASSIFY_TOOL],
    )
    tool_calls = response.message.tool_calls or []
    if tool_calls:
        return _coerce(dict(tool_calls[0].function.arguments))
    return _parse_content_fallback(response.message.content or "")


async def classify_batch(rows: list[dict]) -> list[dict]:
    """Classify many photos concurrently. rows: [{photo_id, title, description}].

    Returns [{photo_id, label, confidence, reasoning, model}].
    """
    client = AsyncClient(host=os.environ.get("OLLAMA_HOST"))
    sem = asyncio.Semaphore(MAX_CONCURRENCY)

    async def one(row: dict) -> dict:
        async with sem:
            result = await classify_text(client, row.get("title"), row.get("description"))
            return {"photo_id": row["photo_id"], "model": MODEL, **result}

    return await asyncio.gather(*(one(r) for r in rows))
