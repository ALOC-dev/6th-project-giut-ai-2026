"""처리 결과(백엔드 응답)와 실패를 읽기 좋게 포맷팅해 SNS(→ 이메일)로 알림

- SNS_ON_SUCCESS_ARN: 백엔드가 정상 응답한 실행, 새 게시물이 없는 정기 수집
- SNS_ON_FAILURE_ARN: 예외로 끝난 실행, 백엔드가 4xx/5xx로 응답한 실행

Lambda destination은 반환값을 한 줄 JSON으로 직렬화해 포맷을 지정할 수 없으므로 직접 발행
코드에서 알릴 수 없는 실패(import 오류, 제한시간 초과 등)는 on-failure destination이 같은 실패 토픽으로 전달
- 이미 알린 실패는 NotifiedError로 끝내고, 토픽의 구독 필터가 errorType으로 걸러 중복 메일을 막음
- 필터가 본문을 검사하므로 메시지는 항상 JSON이어야 함 (아니면 메일이 오지 않음)

필요한 권한: Lambda 실행 역할에 위 두 토픽에 대한 sns:Publish
"""

from datetime import datetime, timezone
import json
import logging
import traceback

import boto3
from botocore.config import Config

from config.settings import settings
from services.backend_client import BackendResponseError
from services.pipeline.finalize import summarize_response
from storage.failed_attempts import record_failed_attempt

logger = logging.getLogger(__name__)

# Lambda 비동기 호출의 최대 시도 횟수 (첫 실행 + 기본 재시도 2회, Lambda 설정을 바꾸면 함께 수정)
MAX_INVOKE_ATTEMPTS = 3
SNS_MAX_MESSAGE_BYTES = 256 * 1024
MAX_SUBJECT_CHARS = 99  # SNS 제목은 100자 미만
MAX_ERROR_MESSAGE_CHARS = 2_000
MAX_STACK_FRAMES = 20  # 예외가 발생한 쪽부터 담을 호출 스택 수

_sns_client = boto3.client(
    "sns",
    region_name=settings.AWS_REGION,
    config=Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 2}),
)


class NotifiedError(RuntimeError):
    """실패 알림을 이미 발행한 예외 (이름이 구독 필터 정책에 쓰이므로 바꾸면 필터도 함께 수정)"""


def _processed_result(result: dict | None) -> dict:
    """배치 처리 결과를 꺼냄 (정기 수집에서 바로 처리한 결과는 processed 안에 있음)"""
    result = result or {}
    return result.get("processed") or result


def _to_json(content: dict) -> str:
    """탭으로 들여쓴 JSON (SNS 제한을 넘으면 한 줄 JSON)

    백엔드 응답 본문 크기는 summarize_response에서 이미 제한되므로 한 줄이면 제한 안에 들어감
    """
    text = json.dumps(content, ensure_ascii=False, indent="\t", default=str)
    if len(text.encode("utf-8")) > SNS_MAX_MESSAGE_BYTES:
        text = json.dumps(
            content, ensure_ascii=False, separators=(",", ":"), default=str
        )
    return text


def format_response(backend_response: dict, log_uris: list[str]) -> str:
    """백엔드 응답(status_code, body)에 로그 파일 위치(log_files)를 더한 JSON"""
    return _to_json({**backend_response, "log_files": log_uris})


def format_error(
    exc: Exception, event: dict, lambda_context, log_uris: list[str]
) -> str:
    """백엔드 응답이 없는 최종 실패를 Lambda on-failure destination 메시지와 같은 구조로 들여써 담음"""
    # 재시도도 요청 ID가 같으므로 CloudWatch에서 모든 시도의 로그를 찾을 수 있음
    request_id = getattr(lambda_context, "aws_request_id", None)
    now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    record = {
        "version": "1.0",
        "timestamp": now.replace("+00:00", "Z"),
        "requestContext": {
            "requestId": request_id,
            "functionArn": getattr(lambda_context, "invoked_function_arn", None),
            "condition": "RetriesExhausted",
            "approximateInvokeCount": MAX_INVOKE_ATTEMPTS,
        },
        "requestPayload": event,
        "responseContext": {
            "statusCode": 200,  # 비동기 호출에서 함수가 예외로 끝나면 항상 200 + Unhandled
            "executedVersion": getattr(lambda_context, "function_version", None),
            "functionError": "Unhandled",
        },
        "responsePayload": {
            "errorMessage": str(exc)[:MAX_ERROR_MESSAGE_CHARS],
            "errorType": type(exc).__name__,
            "requestId": request_id,
            "stackTrace": traceback.format_tb(
                exc.__traceback__, limit=-MAX_STACK_FRAMES
            ),
        },
        "log_files": log_uris,
    }
    return _to_json(record)


def _publish(topic_setting: str, subject: str, message: str) -> bool:
    """토픽이 설정되어 있으면 발행 (반환값: 발행했는지)"""
    topic_arn = getattr(settings, topic_setting)
    if not topic_arn:
        logger.error("%s이 설정되지 않아 알림을 보내지 못함: %s", topic_setting, subject)
        return False
    # 제목은 ASCII만 허용됨
    _sns_client.publish(TopicArn=topic_arn, Subject=subject, Message=message)
    return True


def _publish_response(backend_response: dict, log_uris: list[str]) -> bool:
    """백엔드 응답을 상태 코드에 맞는 토픽으로 발행 (4xx/5xx는 실패)"""
    status_code = backend_response["status_code"]
    failed = status_code >= 400
    return _publish(
        "SNS_ON_FAILURE_ARN" if failed else "SNS_ON_SUCCESS_ARN",
        f"[giut-ai] {'Failure' if failed else 'Success'}: backend response {status_code}",
        format_response(backend_response, log_uris),
    )


def _notify_collection(result: dict, log_uris: list[str]) -> None:
    """정기 수집에서 새 게시물이 없으면 성공으로 알림"""
    if result.get("collected") == 0:
        _publish(
            "SNS_ON_SUCCESS_ARN",
            "[giut-ai] Success: no pages to send",
            _to_json(
                {
                    "message": "새로 수집된 게시물이 없어 보낼 페이지가 없습니다.",
                    "collected_count": 0,
                    "log_files": log_uris,
                }
            ),
        )


def notify_result(result: dict | None, log_uris: list[str]) -> None:
    """예외 없이 끝난 실행의 백엔드 응답을 알림

    백엔드로 전송하지 않은 실행은 새 게시물이 없는 정기 수집만 알림

    백엔드가 요청을 거부한 응답(400, 422 등)은 재시도하지 않으려고 정상 반환된 것이므로 실패로 알림
    발행 실패는 로그만 남김 (예외를 전파하면 이미 끝난 처리를 Lambda가 재시도함)
    """
    try:
        _notify_collection(result or {}, log_uris)
        backend_response = _processed_result(result).get("backend_response")
        if backend_response is not None:
            _publish_response(backend_response, log_uris)
    except Exception:
        logger.exception("처리 결과 알림 발행 실패")


def _is_last_attempt(lambda_context) -> bool:
    """이번 실패를 기록하고, 더 이상 재시도되지 않는 마지막 시도인지 확인"""
    request_id = getattr(lambda_context, "aws_request_id", None)
    if not request_id:
        logger.warning("요청 ID가 없어 몇 번째 시도인지 알 수 없음, 실패 알림 생략")
        return False
    attempt = record_failed_attempt(request_id)
    logger.info("실패 횟수 %d/%d: %s", attempt, MAX_INVOKE_ATTEMPTS, request_id)
    return attempt >= MAX_INVOKE_ATTEMPTS


def notify_error(
    exc: Exception, event: dict, lambda_context, log_uris: list[str]
) -> bool:
    """예외로 끝난 실행을 실패로 알림 (백엔드 5xx 등 오류 응답이 원인이면 그 응답을 보냄)

    재시도로 해결될 수 있으므로 마지막 시도에서만 발행
    횟수를 세지 못했거나(S3 오류, 앞선 시도의 강제 종료) 발행에 실패하면 로그만 남기고 False를 반환
    → 원래 예외가 전파되어 재시도 소진 후 on-failure destination이 대신 알림
    반환값: 알림을 발행했는지
    """
    try:
        if not _is_last_attempt(lambda_context):
            return False
        if isinstance(exc, BackendResponseError):
            return _publish_response(summarize_response(exc.response), log_uris)
        return _publish(
            "SNS_ON_FAILURE_ARN",
            f"[giut-ai] Failure: {type(exc).__name__}"[:MAX_SUBJECT_CHARS],
            format_error(exc, event, lambda_context, log_uris),
        )
    except Exception:
        logger.exception("실패 알림 발행 실패")
        return False
