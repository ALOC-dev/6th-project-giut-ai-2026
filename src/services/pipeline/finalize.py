"""텍스트/이미지 단계 공통 마무리: 필드 병합·필터링, 백엔드 전송, 처리 완료 기록"""

import asyncio
from datetime import date, datetime
import logging

from api.dto import CompetitionBatchRequest
from common.types import ActivityKind, Category, TargetParticipants
from config.settings import settings
from llm.schema import ExtractedFields
from llm.prompts import FIELD_DESCRIPTIONS
from services.backend_client import summarize_response
from services.backend_delivery import deliver_competitions
from storage.batch_context import save_batch_context

logger = logging.getLogger(__name__)

# CompetitionBatchRequest로 보낼 필드 (context의 source, keys 등 내부용 키 제외)
COMPETITION_FIELDS = (*FIELD_DESCRIPTIONS, "images", "urls")


class ActivityFilteredError(Exception):
    """필드 추출 결과가 등록 기준에 맞지 않아 걸러질 때 발생하는 예외 (정상 필터링)"""


def ensure_valid_activity(fields: dict) -> None:
    """부적합 활동 필터링 (활동 종류, 참가 대상이 부적절하거나 마감일이 지난 경우 예외)"""
    application_end_at = fields.get("application_end_at")
    target_participants = fields.get("target_participants")
    activity_kind = fields.get("activity_kind")

    error_message = ""
    if activity_kind == ActivityKind.INVALID_ACTIVITY:
        error_message = "공모전 및 대외활동에 해당하지 않습니다."
    elif target_participants == TargetParticipants.NONE:
        error_message = "대학(원)생이 참가할 수 없는 활동입니다."
    elif (
        application_end_at is not None
        and application_end_at < datetime.now(settings.TIMEZONE).date()
    ):
        error_message = "마감일이 지난 활동입니다."

    if error_message:
        logger.debug("[필터링됨] %s", fields)
        raise ActivityFilteredError(error_message)


DATE_KEYS = ("application_start_at", "application_end_at")


def warn_suspicious_dates(
    fields: dict, reference_date: str | None, source_url: str | None
) -> None:
    """연도를 잘못 추정했을 가능성이 있는 날짜 조합을 경고 로그로 남김 (값은 보정하지 않음)

    - 마감일 < 기준일(게시일): 마감일 연도를 1년 이르게 잡았을 가능성 (마감 지난 활동으로 필터링됨)
    - 시작일 > 마감일: 시작일 연도를 1년 늦게 잡았을 가능성
    """
    start = fields.get("application_start_at")
    end = fields.get("application_end_at")
    if end is not None and reference_date and end < date.fromisoformat(reference_date):
        logger.warning(
            "마감일(%s)이 기준일(%s)보다 이전, 연도 추정 오류 가능: %s",
            end,
            reference_date,
            source_url,
        )
    if start is not None and end is not None and start > end:
        logger.warning(
            "시작일(%s)이 마감일(%s)보다 이후, 연도 추정 오류 가능: %s",
            start,
            end,
            source_url,
        )


def deserialize_fields(fields: dict) -> dict:
    """S3에 문자열로 저장된 필드 값(Enum value, ISO 날짜)을 다시 파이썬 객체로 변환"""
    if not fields:
        return {}
    return ExtractedFields.subset_model(list(fields)).model_validate(fields).to_dict()


def build_competition_fields(context: dict) -> dict:
    """응답이 합쳐진 context를 CompetitionBatchRequest 필드 형태로 모은 뒤 필터링

    ActivityFilteredError: 등록 기준에 맞지 않는 활동
    """
    fields = {key: None for key in FIELD_DESCRIPTIONS}
    fields.update(deserialize_fields(context.get("prefilled", {})))
    fields.update({key: context[key] for key in COMPETITION_FIELDS if key in context})
    if fields.get("images") is not None:
        # 콘테스트코리아 대표 이미지가 없으면 빈 문자열이 들어오므로 제외
        fields["images"] = [url for url in fields["images"] if url]

    warn_suspicious_dates(
        fields, context.get("reference_date"), context.get("source_url")
    )
    ensure_valid_activity(fields)
    return fields


def finalize_competition(fields: dict) -> dict:
    """카테고리 기본값 지정 후 전송 전 개별 검증"""
    if not fields["category"]:
        # 카테고리 분류에 실패했을 경우 '기타'로 분류
        fields["category"] = [Category.ETC]

    # 백엔드 전송 시 한 건 때문에 전체 요청이 실패하지 않도록 미리 개별 검증
    CompetitionBatchRequest.model_validate(fields)
    return fields


def record_failure(failed: dict[str, str] | None, custom_id: str, exc: Exception):
    if failed is not None:
        failed[custom_id] = f"{type(exc).__name__}: {exc}"


def describe_failures(contexts: dict[str, dict], failed: dict[str, str]) -> list[str]:
    """실패 알림에 담을 페이지별 실패 내용 (게시물 주소와 사유)"""
    return [
        f"{contexts.get(custom_id, {}).get('source_url') or custom_id} ({reason})"
        for custom_id, reason in failed.items()
    ]


def report_failures(kind: str, context_s3_key: str, failed: dict[str, str]) -> None:
    """실패 페이지는 컨텍스트 문서의 failed에 남아 수동 재처리 가능 (수집 상태는 이미 진행됨)"""
    if failed:
        logger.error(
            "%s 배치에서 처리하지 못한 페이지 %d건 (재처리 필요, 컨텍스트: %s): %s",
            kind,
            len(failed),
            context_s3_key,
            ", ".join(failed),
        )


def annotate_exception(exc: Exception, **info) -> None:
    """실패 알림에 쓸 정보를 예외에 표시 (속성을 붙일 수 없는 예외면 생략해 원래 예외를 가리지 않음)"""
    try:
        for name, value in info.items():
            setattr(exc, name, value)
    except Exception:
        logger.warning("예외에 알림 정보를 표시하지 못함: %s", type(exc).__name__)


async def post_once(
    context_s3_key: str, batch_doc: dict, competitions: list[dict]
) -> bool:
    """모든 백엔드에 전송 후 문서에 backend_sent_at 기록 (이후 단계 실패로 재처리될 때 중복 전송 방지)

    COMPETITIONS_API_URL의 모든 주소가 받아야 전송 성공. 일부만 실패하면 실패로 처리하되,
    이미 받은 곳은 문서의 backend_accepted(주소별 응답)에 남겨 재처리 때 다시 보내지 않음
    - 요청 내용 문제인 4xx(400, 422 등): 웹훅 재전송으로 반복 실패하지 않도록 예외를 전파하지 않고
      문서에 backend_error와 전송하지 못한 목록(unsent_competitions)을 남겨 수동 재전송
      (목록은 전체 공모전이므로, 아직 받지 않은 주소인 unsent_servers에만 재전송)
    - 그 외 실패(5xx, 연결 오류, 401/403/408/429)가 한 곳이라도 있으면: 예외 전파 → Lambda 비동기 재시도
    (상태 코드 분류는 backend_client의 재시도 정책, 주소별 전송은 backend_delivery 참고)
    백엔드 응답은 문서의 backend_response에 저장 (재처리돼도 알림에 담을 수 있도록)
    - 성공: 첫 번째 주소의 응답, 거부: 첫 번째로 거부한 곳의 응답과 주소별 결과(servers)
    반환값: 모든 백엔드에 전송했는지(이미 전송한 경우 포함)
    """
    if batch_doc.get("backend_sent_at"):
        logger.info("이미 백엔드로 전송된 컨텍스트, 전송 생략: %s", context_s3_key)
        return True
    if competitions:
        # 일부 백엔드만 받고 재시도될 때 받은 곳에 다시 보내지 않도록 문서에 함께 저장됨
        accepted = batch_doc.setdefault("backend_accepted", {})
        result = await deliver_competitions(competitions, accepted)
        if result.is_rejected:
            logger.error(
                "백엔드가 요청을 거부함, 재시도 중단하고 컨텍스트에 기록: %s (%s)",
                result.servers,
                context_s3_key,
            )
            response = result.error.response
            batch_doc["backend_error"] = {
                "status_code": response.status_code,
                "body": response.text[:2000],
                "servers": result.servers,
                "at": datetime.now(settings.TIMEZONE),
            }
            batch_doc["backend_response"] = {
                **summarize_response(response),
                "servers": result.servers,
            }
            batch_doc["unsent_competitions"] = competitions
            batch_doc["unsent_servers"] = [
                url for url in result.servers if url not in accepted
            ]
            await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)
            return False
        if result.error:
            logger.error(
                "백엔드 전송 실패, 재시도 필요: %s (%s)", result.servers, context_s3_key
            )
            # 최종 실패 시 알림에 담을 정보: 건수(전송하지 못한 공모전 + 추출에 실패한 페이지), 주소별 결과
            annotate_exception(
                result.error,
                failed_count=len(competitions) + len(batch_doc.get("failed", {})),
                backend_servers=result.servers,
            )
            if accepted:
                try:
                    await asyncio.to_thread(
                        save_batch_context, context_s3_key, batch_doc
                    )
                except Exception:
                    # 원래 예외를 가리지 않도록 로그만 남김 (다시 보내도 백엔드가 중복을 건너뜀)
                    logger.exception("전송된 백엔드 기록 실패: %s", context_s3_key)
            raise result.error
        batch_doc["backend_response"] = result.response
    batch_doc["backend_sent_at"] = datetime.now(settings.TIMEZONE)
    batch_doc["sent_count"] = len(competitions)
    await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)
    return True


async def mark_processed(context_s3_key: str, batch_doc: dict) -> None:
    """웹훅 중복 수신 시 다시 처리하지 않도록 컨텍스트 문서에 처리 완료 시각 기록"""
    batch_doc["processed_at"] = datetime.now(settings.TIMEZONE)
    await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)
