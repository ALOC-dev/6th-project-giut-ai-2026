import sys
import types

# 테스트에서 실제 OpenAI 클라이언트를 만들지 않도록 모듈을 대체 (각 테스트에서 client를 교체)
_openai_stub = types.ModuleType("src.llm.openai_client")
_openai_stub.client = None
_openai_stub.create_json_completion = None
sys.modules.setdefault("src.llm.openai_client", _openai_stub)
