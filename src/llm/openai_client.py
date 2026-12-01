from openai import AsyncOpenAI
from config.settings import settings

# SDK 기본값(요청당 10분, 재시도 2회)이면 API Gateway 제한(29초)을 넘겨 504가 나므로 명시
# (요청 1건 최대 약 20초: 10초 x 2회)
OPENAI_TIMEOUT_SECONDS = 10.0
OPENAI_MAX_RETRIES = 1

client = AsyncOpenAI(
    api_key=settings.OPENAI_API_KEY,
    timeout=OPENAI_TIMEOUT_SECONDS,
    max_retries=OPENAI_MAX_RETRIES,
)

# 필드 추출 요청 공통 설정 (Batch API 요청 본문에 그대로 포함)
EXTRACTION_REQUEST_PARAMS = {
    "model": settings.OPENAI_MODEL,
    "store": False,
    "reasoning_effort": "low",
}
