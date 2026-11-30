"""정기 수집 상태(사이트별 마지막 수집 위치)를 S3에 저장/로드

S3 문서 형식: {사이트 이름: 그 사이트의 수집 상태}
    예) {"contest_korea": {"contest": 202611290001, "activity": 202611290002}}
"""

import json
import logging
from typing import Any

from botocore.exceptions import ClientError

from config.settings import settings
from storage.s3 import s3_client

logger = logging.getLogger(__name__)

# 사이트별 구조로 바꾸기 전 형식의 키 → 사이트 이름
_LEGACY_KEYS = {"contest_korea_last_str_no": "contest_korea"}


def load_collector_state() -> dict[str, Any]:
    """사이트 이름별 수집 상태 로드 (저장된 값이 없거나 읽을 수 없으면 빈 dict)"""
    try:
        response = s3_client.get_object(
            Bucket=settings.BATCH_CONTEXT_S3_BUCKET, Key=settings.COLLECTOR_STATE_S3_KEY
        )
        state = json.loads(response["Body"].read().decode("utf-8"))
        if not isinstance(state, dict):
            raise ValueError("수집 상태가 JSON 객체가 아님")
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "NoSuchKey":
            logger.exception(
                "수집 상태를 읽을 수 없음: %s", settings.COLLECTOR_STATE_S3_KEY
            )
        return {}
    except ValueError:
        logger.exception("수집 상태 형식 오류: %s", settings.COLLECTOR_STATE_S3_KEY)
        return {}

    for legacy_key, name in _LEGACY_KEYS.items():
        if legacy_key in state:
            state.setdefault(name, state[legacy_key])
            del state[legacy_key]
    return state


def save_collector_state(states: dict[str, Any]) -> None:
    """주어진 사이트의 수집 상태만 갱신 (나머지 사이트 상태는 유지)

    배치 결과 처리 및 백엔드 전송이 성공한 뒤에만 호출할 것 (실패 시 다음 수집에서 재시도)
    """
    merged = {**load_collector_state(), **states}
    s3_client.put_object(
        Bucket=settings.BATCH_CONTEXT_S3_BUCKET,
        Key=settings.COLLECTOR_STATE_S3_KEY,
        Body=json.dumps(merged, indent=2, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json; charset=utf-8",
    )
