import asyncio
from dataclasses import dataclass

from python_mvp.mock_backend import generate_tokens, supported_models
from python_mvp.schemas import ChatMessage


FALLBACK_MODELS = {
    "mock-error": "mock-fast",
}


@dataclass(frozen=True)
class RoutedCompletion:
    tokens: list[str]
    model: str
    fallback_used: bool


@dataclass(frozen=True)
class RoutedToken:
    token: str
    model: str
    fallback_used: bool


class ModelRouter:
    def __init__(self, metrics) -> None:
        self._metrics = metrics
        self._supported_models = set(supported_models())

    async def collect_tokens(
        self,
        model: str,
        messages: list[ChatMessage],
        max_tokens: int,
    ) -> RoutedCompletion:
        self._validate_model(model)
        await self._metrics.route_requested()
        try:
            return RoutedCompletion(
                tokens=await self._collect_from_backend(model, messages, max_tokens),
                model=model,
                fallback_used=False,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            await self._metrics.route_error()
            fallback_model = self._fallback_for(model)
            if fallback_model is None:
                raise
            await self._metrics.route_failover()
            try:
                return RoutedCompletion(
                    tokens=await self._collect_from_backend(
                        fallback_model,
                        messages,
                        max_tokens,
                    ),
                    model=fallback_model,
                    fallback_used=True,
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                await self._metrics.route_error()
                raise

    async def stream_tokens(
        self,
        model: str,
        messages: list[ChatMessage],
        max_tokens: int,
    ):
        self._validate_model(model)
        await self._metrics.route_requested()
        emitted_tokens = 0

        try:
            async for token in generate_tokens(model, messages, max_tokens):
                emitted_tokens += 1
                yield RoutedToken(
                    token=token,
                    model=model,
                    fallback_used=False,
                )
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            await self._metrics.route_error()
            fallback_model = self._fallback_for(model)
            if fallback_model is None or emitted_tokens > 0:
                raise

        await self._metrics.route_failover()
        try:
            async for token in generate_tokens(fallback_model, messages, max_tokens):
                yield RoutedToken(
                    token=token,
                    model=fallback_model,
                    fallback_used=True,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            await self._metrics.route_error()
            raise

    async def _collect_from_backend(
        self,
        model: str,
        messages: list[ChatMessage],
        max_tokens: int,
    ) -> list[str]:
        return [
            token
            async for token in generate_tokens(
                model,
                messages,
                max_tokens,
            )
        ]

    def _validate_model(self, model: str) -> None:
        if model not in self._supported_models:
            raise ValueError(f"unsupported model: {model}")

    def _fallback_for(self, model: str) -> str | None:
        fallback_model = FALLBACK_MODELS.get(model)
        if fallback_model not in self._supported_models:
            return None
        return fallback_model
