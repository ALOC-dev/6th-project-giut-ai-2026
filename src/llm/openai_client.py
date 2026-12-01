from openai import AsyncOpenAI
from config.settings import settings

# SDK 기본값(요청당 10분)이면 응답이 없을 때 Lambda 제한시간까지 멈추므로 명시
# (결과 처리는 웹훅과 분리된 비동기 호출에서 실행되어 API Gateway 29초 제한은 받지 않음)
OPENAI_TIMEOUT_SECONDS = 60.0
OPENAI_MAX_RETRIES = 2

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
