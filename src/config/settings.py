import os
from pathlib import Path
from zoneinfo import ZoneInfo
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parents[2]
load_dotenv(BASE_DIR / ".env")


class Settings:
    OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
    OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-6-luna")

    TEXT_CACHE_KEY = os.getenv("TEXT_CACHE_KEY")
    IMAGE_CACHE_KEY = os.getenv("IMAGE_CACHE_KEY")
    UOS_TEXT_CACHE_KEY = os.getenv("UOS_TEXT_CACHE_KEY")
    UOS_IMAGE_CACHE_KEY = os.getenv("UOS_IMAGE_CACHE_KEY")

    AWS_REGION = os.getenv("AWS_REGION")

    # 배치 결과 처리에 필요한 중간 컨텍스트 저장 버킷
    BATCH_CONTEXT_S3_BUCKET = os.getenv("BATCH_CONTEXT_S3_BUCKET")
    BATCH_CONTEXT_S3_PREFIX = os.getenv("BATCH_CONTEXT_S3_PREFIX", "batch_contexts")
    # BATCH_CONTEXT_S3_BUCKET 안의 정기 수집 상태 객체 키
    COLLECTOR_STATE_S3_KEY = os.getenv("COLLECTOR_STATE_S3_KEY", "collector_state.json")

    # 로그 저장 버킷 (별도 버킷 분리 전까지는 컨텍스트 버킷과 동일)
    LOG_S3_BUCKET = os.getenv("LOG_S3_BUCKET", BATCH_CONTEXT_S3_BUCKET)
    LOG_S3_PREFIX = os.getenv("LOG_S3_PREFIX", "logs")

    X_AI_API_KEY = os.getenv("X_AI_API_KEY")
    # 추출 결과를 전송할 백엔드 주소 (쉼표로 구분해 여러 개 지정 가능, 사용 시 competitions_api_urls)
    COMPETITIONS_API_URL = os.getenv("COMPETITIONS_API_URL")

    # 처리 성공·실패 알림을 발행할 SNS 토픽 (없으면 알림만 생략)
    SNS_ON_SUCCESS_ARN = os.getenv("SNS_ON_SUCCESS_ARN")
    SNS_ON_FAILURE_ARN = os.getenv("SNS_ON_FAILURE_ARN")

    # 배치 완료 웹훅을 받을 API Gateway 주소 ({주소}/webhook/openai/text, /images)
    LAMBDA_API_GATEWAY_URL = os.getenv("LAMBDA_API_GATEWAY_URL")
    # 웹훅 엔드포인트별 서명 시크릿 (OpenAI 대시보드에서 엔드포인트마다 발급됨)
    OPENAI_WEBHOOK_SECRET_TEXT = os.getenv("OPENAI_WEBHOOK_SECRET_TEXT")
    OPENAI_WEBHOOK_SECRET_IMAGE = os.getenv("OPENAI_WEBHOOK_SECRET_IMAGE")

    TIMEZONE = ZoneInfo("Asia/Seoul")

    @property
    def competitions_api_urls(self) -> list[str]:
        """COMPETITIONS_API_URL을 쉼표로 나눈 주소 목록 (공백·중복 제거, 주소가 없으면 MissingSettingsError)

        쉼표가 포함된 주소는 나뉘므로 사용할 수 없음
        """
        urls = [url.strip() for url in (self.COMPETITIONS_API_URL or "").split(",")]
        urls = list(dict.fromkeys(url for url in urls if url))
        if not urls:
            raise MissingSettingsError("COMPETITIONS_API_URL에 전송할 주소가 없음")
        return urls

    def _is_missing(self, name: str) -> bool:
        if name == "COMPETITIONS_API_URL":
            # ","처럼 값은 있어도 주소가 없는 경우까지 확인
            try:
                return not self.competitions_api_urls
            except MissingSettingsError:
                return True
        return not (getattr(self, name) or "").strip()

    def require(self, *names: str) -> None:
        """필수 환경변수 중 비어 있는 것이 있으면 누락된 이름을 모두 담아 MissingSettingsError

        import 시점에는 검사하지 않음 (테스트·빌드 스크립트는 일부 값만 두고 모듈을 import함)
        → 이벤트 처리를 시작할 때 그 처리에 필요한 값만 검사
        """
        missing = [name for name in names if self._is_missing(name)]
        if missing:
            raise MissingSettingsError(
                "필수 환경변수가 설정되지 않음: " + ", ".join(missing)
            )


class MissingSettingsError(RuntimeError):
    """처리에 필요한 환경변수가 설정되지 않았을 때 발생"""


# 배치 제출부터 결과 처리·백엔드 전송까지 거치는 처리(정기 수집, 배치 결과 처리)의 필수 환경변수
# 정기 수집도 텍스트 요청이 없으면 바로 결과 처리·백엔드 전송까지 하므로 같은 값이 필요
# (캐시 키, LAMBDA_API_GATEWAY_URL, 로그 버킷은 없어도 동작하는 선택값)
PIPELINE_REQUIRED_SETTINGS = (
    "OPENAI_API_KEY",
    "BATCH_CONTEXT_S3_BUCKET",
    "COMPETITIONS_API_URL",
    "X_AI_API_KEY",
)

settings = Settings()
