import sys
import types

# 테스트에서 실제 OpenAI 클라이언트를 만들지 않도록 모듈을 대체 (각 테스트에서 client를 교체)
_openai_stub = types.ModuleType("llm.openai_client")
_openai_stub.client = None
_openai_stub.EXTRACTION_REQUEST_PARAMS = {
    "model": "test-model",
    "store": False,
    "reasoning_effort": "low",
}
sys.modules.setdefault("llm.openai_client", _openai_stub)
