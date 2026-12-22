"""여러 계층(api, llm, parsers, services, sources)에서 공통으로 쓰는 타입

Enum 멤버 이름은 백엔드 전송 시 그대로 직렬화되므로(api/dto.py의 EnumName) 변경 금지
"""

from enum import Enum
from typing import Literal

# 배치 요청 종류: 웹훅 경로, 배치 metadata, 프롬프트 선택, 사용량 로그에서 공통 사용
BatchRequestType = Literal["text", "image"]


class UrlType(Enum):
    SOURCE_ORIGINAL = "SOURCE_ORIGINAL"
    OFFICIAL = "OFFICIAL"


class TargetParticipantsEnum(Enum):
    UNIV_ONLY = "대학생만 가능"
    ALL = "대학생 및 일반인"
    NONE = "대학생 참여 불가능"


class ActivityKindEnum(Enum):
    CONTEST = "공모전"
    COMPETITION = "경진대회"
    HACKATHON = "해커톤"
    SUPPORTERS = "서포터즈"
    VOLUNTEER = "봉사"
    STARTUP = "창업"
    EDUCATION = "교육/프로그램"
    OVERSEAS_EXPERIENCE = "해외탐방"
    NETWORKING = "행사/네트워킹"
    ETC = "기타"
    INVALID_ACTIVITY = "부적합"
    # INTERNSHIP = "인턴/직무체험" #확정아님


class CategoryEnum(Enum):
    IDEA = "기획/아이디어"
    MARKETING = "홍보/마케팅"
    AI_DATA = "AI/데이터"
    IT_DEVELOP = "IT/개발"
    SCIENCE_ENGINEERING = "과학/공학"
    DESIGN = "디자인"
    PHOTO_CONTENTS = "사진/영상/콘텐츠"
    LITERATURE = "문학/글쓰기"
    RESEARCH = "학술/연구"
    CULTURE_ARTS = "문화/예체능"
    ETC = "기타"
