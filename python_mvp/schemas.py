from pydantic import BaseModel, Field


class ChatMessage(BaseModel):
    role: str
    content: str


class ChatCompletionRequest(BaseModel):
    model: str = "mock-fast"
    messages: list[ChatMessage]
    stream: bool = False
    max_tokens: int = Field(default=32, ge=1, le=512)
