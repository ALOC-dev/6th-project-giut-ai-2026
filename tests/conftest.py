import sys
import types

import pytest

from config.settings import PIPELINE_REQUIRED_SETTINGS, settings

# 테스트에서 실제 OpenAI 클라이언트를 만들지 않도록 모듈을 대체 (각 테스트에서 client를 교체)
_openai_stub = types.ModuleType("llm.openai_client")
_openai_stub.client = None
_openai_stub.EXTRACTION_REQUEST_PARAMS = {
    "model": "test-model",
    "store": False,
    "reasoning_effort": "low",
}
sys.modules.setdefault("llm.openai_client", _openai_stub)


@pytest.fixture(autouse=True)
def _required_settings(monkeypatch):
    """필수 환경변수를 테스트용 값으로 채움 (로컬 .env 유무와 관계없이 같은 결과가 나오도록)

    누락 상황은 각 테스트에서 monkeypatch.setattr(settings, 이름, None)으로 만듦
    """
    for name in PIPELINE_REQUIRED_SETTINGS:
        monkeypatch.setattr(settings, name, f"test-{name.lower()}")
    # 로컬 .env에 토픽이 있어도 테스트에서 실제 알림을 보내지 않도록 비움
    monkeypatch.setattr(settings, "SNS_ON_SUCCESS_ARN", None)
    monkeypatch.setattr(settings, "SNS_ON_FAILURE_ARN", None)
