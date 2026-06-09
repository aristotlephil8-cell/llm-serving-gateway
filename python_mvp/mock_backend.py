import asyncio
import random

from python_mvp.schemas import ChatMessage


MODEL_DELAYS_SECONDS = {
    "mock-fast": 0.020,
    "mock-slow": 0.100,
    "mock-error": 0.050,
}


def supported_models() -> list[str]:
    return sorted(MODEL_DELAYS_SECONDS.keys())


async def generate_tokens(
    model: str,
    messages: list[ChatMessage],
    max_tokens: int,
):
    if model not in MODEL_DELAYS_SECONDS:
        raise ValueError(f"unsupported model: {model}")

    if model == "mock-error" and random.random() < 0.25:
        raise RuntimeError("mock-error failed before token generation")

    prompt_hint = _prompt_hint(messages)
    delay = MODEL_DELAYS_SECONDS[model]

    for index in range(max_tokens):
        await asyncio.sleep(delay)
        if model == "mock-error" and random.random() < 0.08:
            raise RuntimeError("mock-error failed during token generation")
        yield f"{prompt_hint}_{index + 1} "


def _prompt_hint(messages: list[ChatMessage]) -> str:
    for message in reversed(messages):
        if message.role == "user" and message.content.strip():
            cleaned = "".join(
                char.lower() if char.isalnum() else "_"
                for char in message.content.strip()[:16]
            ).strip("_")
            return cleaned or "token"
    return "token"
