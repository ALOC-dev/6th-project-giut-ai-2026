"""처리 결과(백엔드 응답)와 실패를 읽기 좋게 포맷팅해 SNS(→ 이메일)로 알림

- SNS_ON_SUCCESS_ARN: 백엔드가 정상 응답한 실행, 새 게시물이 없는 정기 수집
- SNS_ON_FAILURE_ARN: 예외로 끝난 실행, 백엔드가 4xx/5xx로 응답한 실행,
  수집·추출에 실패한 게시물 (나머지 게시물의 백엔드 전송 결과와 별도로 발행)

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
from storage.failed_attempts import clear_failed_attempts, record_failed_attempt

logger = logging.getLogger(__name__)

# Lambda 비동기 호출의 최대 시도 횟수 (첫 실행 + 기본 재시도 2회, Lambda 설정을 바꾸면 함께 수정)
MAX_INVOKE_ATTEMPTS = 3
SNS_MAX_MESSAGE_BYTES = 256 * 1024
MAX_SUBJECT_CHARS = 99  # SNS 제목은 100자 미만
MAX_ERROR_MESSAGE_CHARS = 2_000
MAX_FAILURE_CHARS = 500  # 수집 실패 내용 한 건의 최대 길이
MAX_STACK_FRAMES = 20  # 예외가 발생한 쪽부터 담을 호출 스택 수

_sns_client = boto3.client(
    "sns",
    region_name=settings.AWS_REGION,
    config=Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 2}),
)


class NotifiedError(RuntimeError):
    """실패 알림을 이미 발행한 예외 (이름이 구독 필터 정책에 쓰이므로 바꾸면 필터도 함께 수정)"""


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


def format_response(
    backend_response: dict, log_uris: list[str], counts: dict[str, int] | None = None
) -> str:
    """백엔드 응답(status_code, body)에 처리 건수(counts)와 로그 파일 위치(log_files)를 더한 JSON"""
    # 본문이 길어도 건수가 먼저 보이도록 앞에 둠
    return _to_json({**(counts or {}), **backend_response, "log_files": log_uris})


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


def _publish_response(
    backend_response: dict, log_uris: list[str], counts: dict[str, int] | None = None
) -> bool:
    """백엔드 응답을 상태 코드에 맞는 토픽으로 발행 (4xx/5xx는 실패)"""
    status_code = backend_response["status_code"]
    failed = status_code >= 400
    subject = f"[giut-ai] {'Failure' if failed else 'Success'}: backend response {status_code}"
    if counts:
        subject += f" (success {counts['success_count']}, failed {counts['failed_count']})"
    return _publish(
        "SNS_ON_FAILURE_ARN" if failed else "SNS_ON_SUCCESS_ARN",
        subject,
        format_response(backend_response, log_uris, counts),
    )


def _publish_failures(
    subject: str, message: str, failures: list[str], log_uris: list[str], **details
) -> None:
    """처리하지 못한 페이지 목록을 실패로 발행"""
    _publish(
        "SNS_ON_FAILURE_ARN",
        f"[giut-ai] Failure: {subject} (failed {len(failures)})",
        _to_json(
            {
                "message": message,
                "failed_count": len(failures),
                "failures": [text[:MAX_FAILURE_CHARS] for text in failures],
                **details,
                "log_files": log_uris,
            }
        ),
    )


def _notify_collection(result: dict, log_uris: list[str]) -> None:
    """정기 수집에서 실패한 사이트·게시물만 실패로 알림. 실패 없이 새 게시물이 없으면 성공으로 알림"""
    failures = result.get("collect_failures")
    if failures:
        _publish_failures(
            "collection",
            "수집하지 못한 사이트 또는 게시물입니다. (정상 수집된 게시물은 계속 처리됩니다)",
            failures,
            log_uris,
        )
    elif result.get("collected") == 0:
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


def _notify_backend_response(result: dict, log_uris: list[str]) -> None:
    """백엔드로 전송한 게시물의 결과를 응답 상태 코드에 따라 성공 또는 실패로 알림"""
    backend_response = result.get("backend_response")
    if backend_response is not None:
        counts = {
            "success_count": result.get("sent", 0),
            "failed_count": result.get("failed", 0) + result.get("rejected", 0),
        }
        _publish_response(backend_response, log_uris, counts)


def _notify_failed_pages(result: dict, log_uris: list[str]) -> None:
    """배치 결과 처리에서 실패한 페이지를 백엔드 응답과 별도로 실패로 알림"""
    if result.get("abandoned"):
        subject = "batch abandoned"
        message = (
            "텍스트 배치가 재제출 후에도 완료되지 못해 처리를 포기한 게시물입니다. "
            f"(배치 {result['abandoned']}, 상태 {result['status']})"
        )
    elif result.get("failures"):
        subject = "extraction"
        message = "처리하지 못한 게시물입니다. (나머지 게시물의 전송 결과는 별도로 알립니다)"
    else:
        return
    _publish_failures(
        subject,
        message,
        result["failures"],
        log_uris,
        context_s3_key=result.get("context_s3_key"),
    )


def notify_result(result: dict | None, log_uris: list[str]) -> None:
    """예외 없이 끝난 실행을 알림 (배치 제출만 했거나 모두 필터링된 실행 등은 알리지 않음)

    백엔드로 전송한 게시물의 결과와 처리하지 못한 게시물은 따로 알리므로 한 실행에서 둘 다 발행될 수 있음
    발행 실패는 로그만 남김 (예외를 전파하면 이미 끝난 처리를 Lambda가 재시도함)
    """
    result = result or {}
    # 정기 수집에서 바로 처리한 결과는 processed 안에 있음
    processed = result.get("processed") or result
    for notify, target in (
        (_notify_collection, result),
        (_notify_backend_response, processed),
        (_notify_failed_pages, processed),
    ):
        try:
            notify(target, log_uris)
        except Exception:
            # 하나가 실패해도 나머지 알림은 보냄
            logger.exception("처리 결과 알림 발행 실패")


def _is_last_attempt(lambda_context) -> bool:
    """이번 실패를 기록하고, 더 이상 재시도되지 않는 마지막 시도인지 확인"""
    request_id = getattr(lambda_context, "aws_request_id", None)
    if not request_id:
        logger.warning("요청 ID가 없어 몇 번째 시도인지 알 수 없음, 실패 알림 생략")
        return False
    attempt = record_failed_attempt(request_id)
    logger.info("실패 횟수 %d/%d: %s", attempt, MAX_INVOKE_ATTEMPTS, request_id)
    if attempt < MAX_INVOKE_ATTEMPTS:
        return False
    clear_failed_attempts(request_id)
    return True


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
