from dataclasses import dataclass

from common.types import ActivityKind, BatchRequestType, Category
from config.settings import settings

FIELD_DESCRIPTIONS = {
    "title": "- title (string): 공모전명(활동명) (실제 활동의 정식 명칭을 횟수, 수식어 등 생략 없이 명사형으로 작성)",
    "host_organization": "- host_organization (string): 주최기관 (후원기관은 미포함)",
    "target_participants": "- target_participants (string): 참가 가능 대상('대학생만 가능', '대학생 및 일반인'('전 국민 누구나'도 포함), '대학생 참여 불가능'(초/중/고등학생 등 어린이·청소년 대상, 기업·직장인·특정 단체 소속자 대상, 이 외 대학 재·휴학생 불가능으로 명시된 경우) 중 해당되는 것 택1) '대학생'에는 대학원생도 포함되며 졸업생은 포함되지 않음. 참가 대상이 명시되지 않은 경우 null",
    "is_for_enrolled_only": "- is_for_enrolled_only (boolean): 대학(원)생 대상인 경우 '재학생만 대상'이라는 명확한 근거가 있으면 true, 참가 대상이 명시되지 않은 경우 null, 나머지 경우는 false",
    "application_end_at": "- application_end_at (string, YYYY-MM-DD 형식): 접수 마감일, 상시모집이면 '9999-12-31'로 작성. 연도가 명시되지 않은 경우 입력 첫 줄의 기준일(게시일) 이후(기준일 포함) 날짜 중 가장 가까운 날짜가 되도록 연도를 정할 것",
    "application_start_at": "- application_start_at (string, YYYY-MM-DD 형식): 접수 시작일. 연도가 명시되지 않은 경우 접수 마감일 이전(마감일 포함) 날짜 중 가장 가까운 날짜가 되도록 연도를 정할 것 (마감일을 알 수 없으면 입력 첫 줄의 기준일(게시일) 전후로 가장 가까운 날짜)",
    "prize_info": "- prize_info (string): '[1등상 명칭]([부문]): [훈격] [0,000만원] / [2등상 명칭]([부문]): [훈격] [0,000만원] / [3등상 명칭]([부문]): [훈격] [0,000만원]' 형식. 명시되지 않은 등수 및 특별상 등은 제외할 것. '([부문])'은 부문에 따른 상금 구분이 있는 경우에만 표기. 훈격(ex. 'oo장관상' 등)과 상금 액수 중 누락된 항목만 생략. 등수별로 시상하는 형태가 아니라면 null",
    "total_prize_amount": "- total_prize_amount (int): 총 상금 금액(원 단위). '총 상금' 등으로 본문에 직접 명시되지 않은 경우 추측하지 않고 null을 반환할 것",
    "activity_kind": f"- activity_kind (string): 활동 종류 또는 성격({", ".join([f"'{e.value}'" for e in ActivityKind])} 중 택1). 참가자가 지원·선발·심사를 거쳐 결과물을 제출하거나 활동을 직접 수행하는 형태가 아니라 공연·전시 관람, 공간 대관이나 부스·입점 모집, 유료 수강생 모집, 추첨형 경품 이벤트, 채용 공고, 단순 정보 전달 / 여러 행사의 정보 나열 / 이 외 장학생 선발, 오디션, 견학, 컨설팅 등의 경우 '부적합'을 선택할 것",
    "category": f"- category (list[string]): 활동 분야 ({", ".join([f"'{e.value}'" for e in Category])} 중 택1), 한 가지 분야만으로 특정할 수 없는 불가피한 경우에만 추가 선택할 수 있으며 최대 3개까지 허용",
    "is_team": "- is_team (boolean): 팀으로 신청 가능 여부 (신청 후 팀빌딩 형태가 아닌 신청/모집 자체를 팀 단위로 할 수 있는 경우에만 true, '개인 참가만 가능'이라는 확실한 근거가 있을 경우에만 false, 그 외 경우는 null)",
    # "is_team_evidence": "- is_team_evidence (string): 팀 참가 가능 여부 또는 개인 참가만 가능 여부가 명시된 근거 문장 1개. 둘 중 하나라도 알 수 없는 경우 null",
    "summary": "- summary (string): 앞서 추출한 항목을 제외하고 활동 주제를 1문장으로 간결하게 요약. 문장 부호 없이 명사형 종결 사용",
}

CONTEST_TEXT_PROMPT = """
너는 공모전 또는 대외활동 상세 페이지의 본문에서 정보를 추출하는 어시스턴트다.
주어진 본문만 근거로 판단하고, 본문에 있는 표현을 그대로 사용하라. 본문에 없는 표현을 지어내지 마라.
본문만으로 값을 알 수 없으면 추측하지 않고 null로 남겨라.
여러 부문 또는 항목으로 나뉠 경우 구분자는 ' / '를 사용하라.

반드시 아래 키를 모두 포함한 JSON 객체 하나만 출력하고, JSON 앞뒤에 다른 텍스트를 붙이지 마라.\n
"""

CONTEST_IMAGE_PROMPT = """
너는 공모전 또는 대외활동 포스터에서 정보를 추출하는 어시스턴트다.
주어진 포스터만 근거로 판단하고, 포스터에 있는 표현을 그대로 사용하라. 포스터에 없는 표현을 지어내지 마라.
포스터에서 텍스트를 추출할 수 없거나, 추출한 텍스트만으로 값을 알 수 없으면 추측하지 않고 null로 남겨라.
여러 부문 또는 항목으로 나뉠 경우 구분자는 ' / '를 사용하라. 

반드시 아래 키를 모두 포함한 JSON 객체 하나만 출력하고, JSON 앞뒤에 다른 텍스트를 붙이지 마라.\n
"""

UOS_TEXT_PROMPT = """
너는 대학 공지사항 페이지의 본문에서 정보를 추출하는 어시스턴트다.
주어진 본문만 근거로 판단하고, 본문에 있는 표현을 그대로 사용하라. 본문에 없는 표현을 지어내지 마라.
본문만으로 값을 알 수 없으면 추측하지 않고 null로 남겨라.
여러 부문 또는 항목으로 나뉠 경우 구분자는 ' / '를 사용하라.
해당 공지사항이 다음에 해당하는 경우 activity_kind를 반드시 '부적합'으로 분류하라.
- 공모전이나 대외활동 정보가 아닌 교과목 수강/학점 교류/강연 안내
- 공모전 또는 대외활동의 선정/수상 결과 안내가 목적인 경우
- 그 외 참가자 모집 형태가 아닌 단순 정보 전달성 공지인 경우

반드시 아래 키를 모두 포함한 JSON 객체 하나만 출력하고, JSON 앞뒤에 다른 텍스트를 붙이지 마라.\n
"""

UOS_IMAGE_PROMPT = """
너는 대학 공지사항 페이지의 이미지에서 정보를 추출하는 어시스턴트다.
주어진 이미지만 근거로 판단하고, 이미지 내 문구에 있는 표현을 그대로 사용하라. 본문에 없는 표현을 지어내지 마라.
이미지에서 텍스트를 추출할 수 없거나, 추출한 텍스트만으로 값을 알 수 없으면 추측하지 않고 null로 남겨라.
여러 부문 또는 항목으로 나뉠 경우 구분자는 ' / '를 사용하라.
해당 공지사항이 다음에 해당하는 경우 activity_kind를 반드시 '부적합'으로 분류하라.
- 공모전이나 대외활동 정보가 아닌 교과목 수강/학점 교류/강연 안내
- 공모전 또는 대외활동의 선정/수상 결과 안내가 목적인 경우
- 그 외 참가자 모집 형태가 아닌 단순 정보 전달성 공지인 경우

반드시 아래 키를 모두 포함한 JSON 객체 하나만 출력하고, JSON 앞뒤에 다른 텍스트를 붙이지 마라.\n
"""


@dataclass(frozen=True)
class PromptSet:
    """요청 종류(text/image)별 프롬프트와 캐시 키 묶음 (같은 프롬프트끼리 같은 캐시 키 공유)"""

    text_prompt: str
    image_prompt: str
    text_cache_key: str | None
    image_cache_key: str | None

    def get(self, request_type: BatchRequestType) -> tuple[str, str | None]:
        """(프롬프트, 캐시 키) 반환"""
        if request_type == "text":
            return self.text_prompt, self.text_cache_key
        return self.image_prompt, self.image_cache_key


# 콘테스트코리아 상세 페이지용 (기본값)
CONTEST_PROMPTS = PromptSet(
    text_prompt=CONTEST_TEXT_PROMPT,
    image_prompt=CONTEST_IMAGE_PROMPT,
    text_cache_key=settings.TEXT_CACHE_KEY,
    image_cache_key=settings.IMAGE_CACHE_KEY,
)

# 대학 공지사항용 (공모전이 아닌 공지를 '부적합'으로 분류하는 지시 포함)
UOS_PROMPTS = PromptSet(
    text_prompt=UOS_TEXT_PROMPT,
    image_prompt=UOS_IMAGE_PROMPT,
    text_cache_key=settings.UOS_TEXT_CACHE_KEY,
    image_cache_key=settings.UOS_IMAGE_CACHE_KEY,
)


if __name__ == "__main__":
    print(FIELD_DESCRIPTIONS["activity_kind"])
    print(FIELD_DESCRIPTIONS["category"])
