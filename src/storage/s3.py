import boto3
from botocore.config import Config

from config.settings import settings

# 작은 JSON 객체만 읽고 쓰므로 S3가 응답하지 않을 때 Lambda 제한시간 전에 에러가 나도록 명시
S3_CONNECT_TIMEOUT_SECONDS = 30  # 연결 수립 대기 시간
S3_READ_TIMEOUT_SECONDS = 30  # 응답 데이터 읽기 대기 시간
S3_MAX_ATTEMPTS = 3  # 첫 요청 포함 최대 시도 횟수

_boto_config = Config(
    connect_timeout=S3_CONNECT_TIMEOUT_SECONDS,
    read_timeout=S3_READ_TIMEOUT_SECONDS,
    retries={"max_attempts": S3_MAX_ATTEMPTS, "mode": "standard"},
)

# 모듈 전역으로 한 번만 생성해 Lambda warm start 시 재사용
s3_client = boto3.client("s3", region_name=settings.AWS_REGION, config=_boto_config)
