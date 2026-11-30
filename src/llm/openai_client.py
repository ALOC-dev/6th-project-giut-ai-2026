from openai import AsyncOpenAI
from config.settings import settings

client = AsyncOpenAI(api_key=settings.OPENAI_API_KEY)

# 필드 추출 요청 공통 설정 (Batch API 요청 본문에 그대로 포함)
EXTRACTION_REQUEST_PARAMS = {
    "model": settings.OPENAI_MODEL,
    "store": False,
    "reasoning_effort": "low",
}
