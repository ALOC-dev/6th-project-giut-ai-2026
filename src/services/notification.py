"""처리 결과(백엔드 응답)와 실패를 읽기 좋게 포맷팅해 SNS(→ 이메일)로 알림

- SNS_ON_SUCCESS_ARN: 백엔드가 정상 응답한 결과(모든 단계가 끝나면 합쳐서 한 번),
  모든 단계에서 게시물이 전부 필터링된 결과, 새 게시물이 없는 정기 수집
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
from services.backend_client import BackendResponseError, summarize_response
from storage.batch_context import (
    image_batch_context_key,
    load_batch_context_if_exists,
)
from storage.failed_attempts import clear_failed_attempts, record_failed_attempt
from storage.pending_results import (
    clear_pending_result,
    load_pending_result,
    save_pending_result,
)

logger = logging.getLogger(__name__)

# Lambda 비동기 호출의 최대 시도 횟수 (첫 실행 + 기본 재시도 2회, Lambda 설정을 바꾸면 함께 수정)
MAX_INVOKE_ATTEMPTS = 3
SNS_MAX_MESSAGE_BYTES = 256 * 1024
MAX_SUBJECT_CHARS = 99  # SNS 제목은 100자 미만
MAX_ERROR_MESSAGE_CHARS = 2_000
MAX_FAILURE_CHARS = 500  # 수집 실패 내용 한 건의 최대 길이
MAX_STACK_FRAMES = 20  # 예외가 발생한 쪽부터 담을 호출 스택 수

STAGE_NAMES = ("text", "image", "image_base64")  # 실행 순서
# 합친 알림에서 상태 코드가 없는 단계의 표시
NOT_SENT = "전송 없음"  # 보낼 게시물이 없었음
UNKNOWN_STATUS = "확인 안 됨"  # 결과를 읽지 못했거나 아직 끝나지 않음 (별도 알림일 수 있음)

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


def format_response(content: dict, log_uris: list[str]) -> str:
    """백엔드 응답 내용(상태 코드, 처리 건수, body)에 로그 파일 위치(log_files)를 더한 JSON"""
    content = {**content, "log_files": log_uris}
    message = _to_json(content)
    if len(message.encode("utf-8")) > SNS_MAX_MESSAGE_BYTES:
        # 여러 단계의 응답을 합치면 한 줄 JSON도 제한을 넘을 수 있음
        content["body"] = "응답이 너무 커서 생략됨 (전체 내용은 log_files 참고)"
        message = _to_json(content)
    return message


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
    servers = getattr(exc, "backend_servers", None)
    if servers:
        # 연결 오류처럼 응답이 없는 백엔드 전송 실패도 어느 주소에서 났는지 확인할 수 있도록 함
        record["servers"] = servers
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


def _publish_error_response(
    backend_response: dict, log_uris: list[str], counts: dict[str, int] | None = None
) -> bool:
    """백엔드의 오류 응답(4xx/5xx)을 실패로 발행"""
    subject = f"[giut-ai] Failure: backend response {backend_response['status_code']}"
    if counts:
        subject += _count_text(counts)
    # 본문이 길어도 건수가 먼저 보이도록 앞에 둠
    content = {**(counts or {}), **backend_response}
    return _publish("SNS_ON_FAILURE_ARN", subject, format_response(content, log_uris))


def _count_text(counts: dict[str, int]) -> str:
    return f" (success {counts['success_count']}, failed {counts['failed_count']})"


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


def _is_processed(context_s3_key: str) -> bool:
    return bool((load_batch_context_if_exists(context_s3_key) or {}).get("processed_at"))


def _hand_over(context_key: str, stage: dict, next_context_key: str) -> bool:
    """이번 단계 결과를 보관해 마지막 단계의 메일에 맡김 (반환값: 맡겼는지, False면 바로 알려야 함)

    다음 단계는 처리 완료를 기록한 뒤에 보관된 결과를 읽으므로, 보관한 뒤에 완료 여부를 확인해야
    거의 동시에 끝나도 결과가 빠지지 않음 (드물게 양쪽 메일에 모두 담길 수는 있음)
    """
    try:
        save_pending_result(context_key, stage)
        if not _is_processed(next_context_key):
            return True
        # 다음 단계가 이미 끝났어도 보관한 결과가 없어졌으면 합친 메일로 보낸 것
        return load_pending_result(context_key) is None
    except Exception:
        logger.exception("처리 결과 보관 실패, 바로 알림: %s", context_key)
        return False


def _stage_name(context_key: str | None, text_context_key: str | None) -> str:
    if not text_context_key or context_key == text_context_key:
        return "text"
    if context_key == image_batch_context_key(text_context_key):
        return "image"
    return "image_base64"


def _load_previous_stages(
    text_context_key: str | None, context_key: str | None
) -> dict[str, dict]:
    """마지막 단계에서 합칠 앞 단계들의 보관된 결과 (컨텍스트 키 → 결과)

    보관된 결과가 없는 단계는 제외 (뒤늦게 보관되면 그 단계가 직접 알리고 지움)
    """
    if not text_context_key:
        return {}
    stages = {}
    for key in (text_context_key, image_batch_context_key(text_context_key)):
        if key == context_key:
            break
        try:
            stage = load_pending_result(key)
        except Exception:
            # 읽지 못한 단계는 지우지 않고 남겨 두고, 나머지 결과는 알림
            logger.exception("보관한 처리 결과 로드 실패, 합친 알림에서 제외: %s", key)
            continue
        if stage:
            stages[key] = stage
    return stages


def _is_accepted(stage: dict) -> bool:
    status_code = stage["status_code"]
    return isinstance(status_code, int) and status_code < 400


def _merge_bodies(stages: list[dict]) -> object:
    """백엔드가 받아들인 단계들의 응답 본문을 하나로 합침 (목록은 이어 붙임)"""
    if len(stages) == 1:
        return stages[0].get("body")
    merged = []
    for stage in stages:
        body = stage.get("body")
        if body is not None:
            merged.extend(body if isinstance(body, list) else [body])
    return merged


def _publish_all_filtered(stages: list[dict], log_uris: list[str]) -> bool:
    """모든 게시물이 필터링되어 보낼 것이 없었음을 성공으로 발행"""
    filtered_count = sum(stage.get("filtered_count", 0) for stage in stages)
    return _publish(
        "SNS_ON_SUCCESS_ARN",
        f"[giut-ai] Success: all pages filtered (filtered {filtered_count})",
        _to_json(
            {
                "message": "수집된 게시물이 모두 필터링되어 보낼 게시물이 없습니다.",
                "filtered_count": filtered_count,
                "log_files": log_uris,
            }
        ),
    )


def _finish_stage(
    stage: dict,
    context_key: str | None,
    text_context_key: str | None,
    next_context_key: str | None,
) -> None:
    """단계 결과를 다음 단계에 맡기거나, 마지막 단계면 앞 단계 결과와 합쳐 성공으로 알림

    stage: status_code(전송하지 않았거나 예외로 끝났으면 설명 문자열), success_count, failed_count,
        filtered_count, body(백엔드가 받아들인 경우만), log_files
    등록된 게시물이 있는 단계가 하나도 없으면 모두 필터링된 경우만 발행 (실패는 따로 알림)
    """
    if next_context_key:
        if _hand_over(context_key, stage, next_context_key):
            return
        # 합쳐 줄 실행이 없으므로 이번 단계 결과만 바로 알림
        previous, pending_keys = {}, [context_key]
    else:
        previous = _load_previous_stages(text_context_key, context_key)
        pending_keys = list(previous)

    name = _stage_name(context_key, text_context_key)
    stages = {_stage_name(key, text_context_key): value for key, value in previous.items()}
    stages[name] = stage

    # 이번 단계까지(다음 단계가 있으면 그 단계까지) 실행됐어야 하는데 결과가 없으면 확인 안 됨으로 표시
    status_codes = {"text_status_code": NOT_SENT, "image_status_code": NOT_SENT}
    for expected in STAGE_NAMES[: STAGE_NAMES.index(name) + 1 + bool(next_context_key)]:
        known = stages.get(expected)
        status_codes[f"{expected}_status_code"] = (
            known["status_code"] if known else UNKNOWN_STATUS
        )
    counts = {
        key: sum(value[key] for value in stages.values())
        for key in ("success_count", "failed_count")
    }
    merged_log_uris = [uri for value in stages.values() for uri in value["log_files"]]
    accepted = [value for value in stages.values() if _is_accepted(value)]
    # 결과를 확인하지 못한 단계가 있으면 모두 필터링됐다고 단정할 수 없으므로 제외
    all_filtered = (
        all(code == NOT_SENT for code in status_codes.values())
        and counts["failed_count"] == 0
        and any(value.get("filtered_count") for value in stages.values())
    )
    is_done = True  # 알릴 내용이 없으면 보관한 결과만 정리
    if accepted:
        is_done = _publish(
            "SNS_ON_SUCCESS_ARN",
            f"[giut-ai] Success: backend response{_count_text(counts)}",
            format_response(
                {**status_codes, **counts, "body": _merge_bodies(accepted)},
                merged_log_uris,
            ),
        )
    elif all_filtered:
        is_done = _publish_all_filtered(list(stages.values()), merged_log_uris)
    if is_done:
        for key in pending_keys:
            clear_pending_result(key)


def _notify_backend_response(result: dict, log_uris: list[str]) -> None:
    """백엔드 전송 결과를 모든 단계(텍스트, 이미지, base64 재시도)가 끝났을 때 합쳐서 알림

    - 다음 단계가 남았으면 이번 결과를 보관만 하고, 마지막 단계에서 합쳐 성공으로 발행
    - 백엔드가 거부한 응답(400, 422 등)은 수동 조치가 필요하므로 기다리지 않고 바로 실패로 발행
      (합친 알림에는 상태 코드와 실패 건수로만 포함)
    """
    response = result.get("backend_response")
    if response is None and "sent" not in result:
        return  # 배치 결과를 처리한 실행이 아님
    counts = {
        "success_count": result.get("sent", 0),
        "failed_count": result.get("failed", 0) + result.get("rejected", 0),
    }
    stage = {
        "status_code": response["status_code"] if response else NOT_SENT,
        **counts,
        "filtered_count": result.get("filtered", 0),
        "log_files": log_uris,
    }
    if _is_accepted(stage):
        stage["body"] = response.get("body")
    elif response:
        _publish_error_response(response, log_uris, counts)
    _finish_stage(
        stage,
        result.get("context_s3_key"),
        result.get("text_context_key"),
        result.get("image_context_s3_key") or result.get("base64_context_s3_key"),
    )


def _notify_failed_stage(exc: Exception, log_uris: list[str]) -> None:
    """재시도까지 모두 실패한 단계를 합친 알림에 반영 (이미 등록된 앞 단계의 결과가 빠지지 않도록)"""
    context_key = getattr(exc, "context_s3_key", None)
    if not context_key:
        return  # 배치 결과를 처리하던 실행이 아님
    batch_doc = load_batch_context_if_exists(context_key) or {}
    if batch_doc.get("processed_at"):
        return
    _finish_stage(
        {**_failed_stage_result(exc, batch_doc), "log_files": log_uris},
        context_key,
        batch_doc.get("text_context_key"),
        batch_doc.get("image_context_s3_key") or batch_doc.get("base64_context_s3_key"),
    )


def _failed_stage_result(exc: Exception, batch_doc: dict) -> dict:
    """예외로 끝난 단계의 상태 코드와 성공/실패/필터링 건수"""
    failed_count = getattr(exc, "failed_count", None)
    response = batch_doc.get("backend_response")
    sent = bool(batch_doc.get("backend_sent_at"))
    # 다음 단계로 넘긴 페이지는 그 단계에서 셈
    handed_over = {
        *batch_doc.get("image_custom_ids", []),
        *batch_doc.get("base64_custom_ids", []),
    }
    page_count = len(batch_doc.get("contexts", {}).keys() - handed_over)
    if failed_count is None and (sent or response):
        # 백엔드 전송은 끝났고 그 뒤(수집 상태 저장 등)에 실패: 실제 전송 결과를 알림
        unsent = [] if sent else batch_doc.get("unsent_competitions", [])
        stage = {
            "status_code": response["status_code"] if response else NOT_SENT,
            "success_count": batch_doc.get("sent_count", 0) if sent else 0,
            "failed_count": len(batch_doc.get("failed", {})) + len(unsent),
        }
        stage["filtered_count"] = (
            page_count - stage["success_count"] - stage["failed_count"]
        )
        if _is_accepted(stage):
            stage["body"] = response.get("body")
        return stage
    if failed_count is None:
        # 백엔드 전송 전에 실패: 이 단계의 페이지 전체
        failed_count = page_count
    return {
        "status_code": (
            exc.response.status_code
            if isinstance(exc, BackendResponseError)
            else f"실패 ({type(exc).__name__})"
        ),
        "success_count": 0,
        "failed_count": failed_count,
    }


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
    """예외 없이 끝난 실행을 알림 (배치 제출만 했거나 이미 처리된 배치를 건너뛴 실행 등은 알리지 않음)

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
        try:
            _notify_failed_stage(exc, log_uris)
        except Exception:
            # 실패 알림은 그대로 보냄
            logger.exception("실패한 단계를 합친 알림에 반영하지 못함")
        if isinstance(exc, BackendResponseError):
            response = summarize_response(exc.response)
            servers = getattr(exc, "backend_servers", None)
            if servers:
                response["servers"] = servers
            return _publish_error_response(response, log_uris)
        return _publish(
            "SNS_ON_FAILURE_ARN",
            f"[giut-ai] Failure: {type(exc).__name__}"[:MAX_SUBJECT_CHARS],
            format_error(exc, event, lambda_context, log_uris),
        )
    except Exception:
        logger.exception("실패 알림 발행 실패")
        return False
