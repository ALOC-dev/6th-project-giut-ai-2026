"""Lambda 비동기 호출의 실패 횟수를 요청 ID별로 S3에 기록

재시도는 요청 ID가 같지만 몇 번째 시도인지는 컨텍스트에 없으므로 직접 셈
객체 키: {BATCH_CONTEXT_S3_PREFIX}/failed_attempts/{요청 ID}.json
"""

from config.settings import settings
from storage.batch_context import load_batch_context_if_exists, save_batch_context


def record_failed_attempt(request_id: str) -> int:
    """이번 실패를 기록하고 지금까지의 실패 횟수(이번 포함)를 반환

    제한시간 초과처럼 코드가 기록하지 못하고 끝난 시도는 횟수에서 빠짐
    """
    key = f"{settings.BATCH_CONTEXT_S3_PREFIX}/failed_attempts/{request_id}.json"
    count = (load_batch_context_if_exists(key) or {}).get("count", 0) + 1
    save_batch_context(key, {"count": count})
    return count
