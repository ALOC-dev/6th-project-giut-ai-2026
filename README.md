# 기웃 AI 서버

공모전 및 대외활동 게시물을 수집해 제목, 접수 기간, 참가 대상, 상금 등의 정보를 구조화하는 데이터 파이프라인입니다.

서울시립대 공지 RSS와 콘테스트코리아를 12시간 간격으로 수집하고, 게시물 본문과 포스터 이미지에서 필요한 필드를 OpenAI Batch API로 추출합니다. 대학(원)생이 참가할 수 없거나 마감된 활동을 걸러낸 뒤 결과를 백엔드 API로 전송합니다.

전체 과정은 AWS Lambda 함수 하나에서 이벤트 종류에 따라 나뉘어 실행됩니다.

## ⚙️ 주요 기능

### 게시물 수집

| 사이트         | 수집 대상                             | 새 게시물 판단 기준                                   |
| -------------- | ------------------------------------- | ----------------------------------------------------- |
| 서울시립대     | 일반 공지·학사 공지 RSS               | 피드별로 마지막 수집 시각 이후에 게시되었는지 확인    |
| 콘테스트코리아 | 공모전/대회·대외활동 목록의 앞 30개씩 | 마지막으로 수집한 게시물 번호(`str_no`)보다 큰지 확인 |

한 사이트의 수집이 실패해도 나머지 사이트는 계속 처리합니다. 콘테스트코리아의 마지막 게시물 번호는 텍스트 배치의 결과 처리가 끝난 뒤에 S3에 저장하므로, 그 전에 실패하면 다음 수집에서 같은 위치부터 다시 시도합니다.

### 필드 추출

파서가 페이지에서 바로 읽은 값은 그대로 사용하고, 비어 있는 필드만 LLM에 요청합니다. 본문에서 찾지 못한 필드가 남아 있고 이미지가 있는 게시물은 이미지 배치를 한 번 더 제출해 포스터에서 값을 채웁니다.

추출하는 필드는 다음과 같습니다.

- 활동명, 주최기관, 활동 종류, 활동 분야, 한 문장 요약
- 참가 대상, 재학생 한정 여부, 팀 신청 가능 여부
- 접수 시작일, 접수 마감일
- 총상금, 등수별 시상 내역

연도가 적히지 않은 날짜는 게시일을 기준으로 해석하도록 요청합니다. 게시일을 알 수 없으면 수집일을 사용합니다.

### 필터링

다음 중 하나에 해당하는 게시물은 백엔드로 보내지 않습니다.

- 채용 공고, 관람·견학 안내, 단순 정보 전달처럼 공모전·대외활동이 아닌 게시물
- 대학(원)생이 참가할 수 없는 활동
- 접수 마감일이 지난 활동

## 🔄 동작 흐름

```mermaid
flowchart TD
    A[EventBridge<br/>매일 00시·12시 KST] --> B[사이트 수집·파싱]
    B --> C[텍스트 배치 제출]
    C --> D[OpenAI Batch API]
    D -- 완료 웹훅 --> E[API Gateway]
    E --> F[서명 검증 후 200 응답]
    F -- Lambda 비동기 호출 --> G[결과 병합·필터링]
    G -- 빈 필드와 이미지가 있음 --> H[이미지 배치 제출]
    H --> D
    G -- 추출 완료 --> I[백엔드 API 전송]
```

Lambda 핸들러(`main.lambda_handler`)는 세 종류의 이벤트를 처리합니다.

| 이벤트                                                | 처리 내용                                                                |
| ----------------------------------------------------- | ------------------------------------------------------------------------ |
| EventBridge 정기 호출                                 | 게시물을 수집하고 텍스트 추출 배치를 제출합니다.                         |
| `POST /webhook/openai/text`, `/webhook/openai/images` | 웹훅 서명을 검증하고, 결과 처리를 비동기 호출로 넘긴 뒤 바로 응답합니다. |
| `{"task": "process_batch", ...}` 비동기 호출          | 배치 결과를 내려받아 병합·필터링하고 백엔드로 전송합니다.                |

배치 제출과 결과 처리는 서로 다른 실행에서 이루어지므로, 게시물별 중간 데이터는 S3에 JSON 문서로 저장해 이어받습니다.

### 실패 처리

| 상황                                             | 처리 방식                                                                                                                                  |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------ |
| 배치가 `failed`, `expired`, `cancelled`로 종료됨 | 같은 입력 파일로 한 번 재제출합니다. 다시 실패하면 텍스트 배치는 처리를 중단하고, 이미지 배치는 받은 결과와 텍스트 단계 값으로 전송합니다. |
| OpenAI가 이미지 URL을 불러오지 못함              | 이미지를 직접 내려받아 base64로 변환한 뒤 별도 배치로 재시도합니다.                                                                        |
| 같은 웹훅이 동시에 여러 번 들어옴                | S3 조건부 쓰기로 만든 잠금을 얻은 실행만 처리하고, 나머지는 Lambda 재시도로 넘깁니다.                                                      |
| 백엔드 연결 오류, 429, 5xx                       | 최대 3회 전송하고, 모두 실패하면 Lambda 재시도로 넘깁니다.                                                                                 |
| 백엔드가 400, 422 등으로 요청을 거부함           | 재시도하지 않고, S3 문서의 `unsent_competitions`에 게시물 목록을, `unsent_servers`에 이 목록을 받지 않은 주소를 남깁니다.                  |
| 일부 게시물의 응답이 잘못됨                      | 텍스트 단계에서는 해당 게시물만 제외하고 사유를 S3 문서의 `failed`에 기록합니다. 이미지 단계에서는 텍스트 단계 값으로 전송합니다.          |

`COMPETITIONS_API_URL`에 주소를 여러 개 지정하면 같은 결과를 모든 주소에 동시에 전송하며, `X_AI_API_KEY`는 공통으로 사용합니다. 쉼표를 구분자로 쓰므로 쿼리스트링 등에 쉼표가 들어간 주소는 지정할 수 없습니다. 모든 주소가 받아야 전송 성공으로 처리합니다. 일부만 실패하면 Lambda 재시도에서는 아직 받지 못한 주소에만 다시 보냅니다. 전송 실패 알림에는 주소별 결과를 `servers`에 담습니다. 거부된 목록을 수동으로 재전송할 때는 `unsent_servers`의 주소에만 보냅니다.

텍스트 배치가 재제출 후에도 실패하면 수집 위치를 갱신하지 않으므로 다음 수집에서 같은 게시물부터 다시 시도합니다.

## 🧩 기술 스택

| 구분       | 기술                            | 역할                                           |
| ---------- | ------------------------------- | ---------------------------------------------- |
| Runtime    | Python 3.13, AWS Lambda         | 수집, 웹훅 수신, 결과 처리 실행                |
| LLM        | OpenAI Batch API                | 본문·이미지에서 필드 추출                      |
| Validation | Pydantic                        | LLM 응답 형식 지정 및 검증, 백엔드 요청 직렬화 |
| Parsing    | Beautiful Soup, feedparser      | HTML 상세 페이지와 RSS 피드 파싱               |
| Image      | Pillow                          | base64 재시도용 이미지 축소·변환               |
| Storage    | Amazon S3                       | 중간 데이터, 수집 상태, 처리 잠금, 로그 저장   |
| Trigger    | Amazon EventBridge, API Gateway | 정기 실행, OpenAI 웹훅 수신                    |
| CI/CD      | GitHub Actions                  | 테스트, 빌드, Lambda 배포, PR 리뷰             |

## 🧱 프로젝트 구조

```text
giut-ai/
├── .github/workflows/     # Lambda 배포, Claude PR 리뷰
├── scripts/
│   └── build_lambda.py    # Lambda 배포용 zip 빌드
├── src/
│   ├── main.py            # Lambda 진입점
│   ├── api/               # 웹훅 수신, 비동기 호출, 백엔드 요청 형식
│   ├── common/            # 공통 Enum 및 타입
│   ├── config/            # 환경 변수
│   ├── llm/               # OpenAI 클라이언트, 프롬프트, 응답 스키마, 웹훅 등록
│   ├── parsers/           # 사이트별 HTML·RSS 파서
│   ├── services/
│   │   ├── backend_client.py    # 백엔드 전송 및 재시도 규칙
│   │   ├── backend_delivery.py  # 여러 백엔드 동시 전송 및 결과 병합
│   │   ├── batch/         # 배치 요청 생성, 제출, 출력 해석
│   │   └── pipeline/      # 수집 → 텍스트 단계 → 이미지 단계 → 전송
│   ├── sources/           # 수집 사이트 정의 및 등록
│   ├── storage/           # S3 문서, 수집 상태, 처리 잠금, 로그
│   ├── utils/             # 이미지 변환, 공식 홈페이지 링크 선별
│   └── requirements.txt
└── tests/
```

## 🚀 개발 환경 설정

Python 3.13이 필요합니다.

```bash
git clone https://github.com/ALOC-dev/6th-project-giut-ai-2026.git
cd 6th-project-giut-ai-2026

python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .venv\Scripts\Activate.ps1

python -m pip install -r src/requirements.txt pytest
```

### 환경 변수

로컬에서는 저장소 루트의 `.env` 파일에, 배포 환경에서는 Lambda 환경 변수에 설정합니다. `AWS_REGION`은 Lambda가 자동으로 제공하므로 로컬에서만 지정합니다.

| 이름                                        | 필수 | 설명                                                 |
| ------------------------------------------- | :--: | ---------------------------------------------------- |
| `OPENAI_API_KEY`                            |  ✓   | OpenAI API 키                                        |
| `BATCH_CONTEXT_S3_BUCKET`                   |  ✓   | 중간 데이터와 수집 상태를 저장할 S3 버킷             |
| `COMPETITIONS_API_URL`                      |  ✓   | 추출 결과를 전송할 백엔드 API 주소 (쉼표로 여러 개)  |
| `X_AI_API_KEY`                              |  ✓   | 백엔드 요청의 `X-AI-API-Key` 헤더 값                 |
| `AWS_REGION`                                | 로컬 | S3·Lambda 클라이언트의 리전                          |
| `LAMBDA_API_GATEWAY_URL`                    | 웹훅 | 웹훅을 받을 API Gateway 주소                         |
| `OPENAI_WEBHOOK_SECRET_TEXT`                | 웹훅 | 텍스트 배치 웹훅의 서명 시크릿                       |
| `OPENAI_WEBHOOK_SECRET_IMAGE`               | 웹훅 | 이미지 배치 웹훅의 서명 시크릿                       |
| `OPENAI_MODEL`                              |      | 필드 추출 모델 (기본값: `gpt-6-luna`)                |
| `TEXT_CACHE_KEY`, `IMAGE_CACHE_KEY`         |      | 콘테스트코리아 프롬프트 캐시 키                      |
| `UOS_TEXT_CACHE_KEY`, `UOS_IMAGE_CACHE_KEY` |      | 서울시립대 프롬프트 캐시 키                          |
| `BATCH_CONTEXT_S3_PREFIX`                   |      | 중간 데이터 경로 (기본값: `batch_contexts`)          |
| `COLLECTOR_STATE_S3_KEY`                    |      | 수집 상태 객체 키 (기본값: `collector_state.json`)   |
| `LOG_S3_BUCKET`                             |      | 로그 버킷 (기본값: `BATCH_CONTEXT_S3_BUCKET`과 동일) |
| `LOG_S3_PREFIX`                             |      | 로그 경로 (기본값: `logs`)                           |
| `SNS_ON_SUCCESS_ARN`                        |      | 성공 알림을 보낼 SNS 토픽 (없으면 알림 생략)         |
| `SNS_ON_FAILURE_ARN`                        |      | 실패 알림을 보낼 SNS 토픽 (없으면 알림 생략)         |

`웹훅`으로 표시한 값이 없어도 배치는 제출되지만, 완료 웹훅을 받아 결과를 처리할 수 없습니다.

### 테스트

```bash
python -m pytest tests -q
```

OpenAI 클라이언트는 테스트용 객체로 대체되므로 API 키가 없어도 됩니다. boto3 클라이언트 생성에 필요한 `AWS_REGION`은 설정해야 합니다.

## 📦 배포

`src/`, `scripts/build_lambda.py`, 배포 워크플로 중 하나가 변경되어 `main`에 반영되면 GitHub Actions가 테스트와 빌드를 거쳐 Lambda 코드를 업데이트합니다. Actions 탭에서 `Deploy Lambda`를 직접 실행할 수도 있으며, 이때도 `main` 브랜치에서만 배포됩니다.

저장소에 다음 값을 등록해야 합니다.

- **Variables:** `AWS_REGION`, `LAMBDA_FUNCTION_NAME`
- **Secrets:** `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`
- **Secrets (PR 리뷰용):** `CLAUDE_CODE_OAUTH_TOKEN`

배포 패키지만 만들려면 다음 명령을 실행합니다. 모든 운영체제에서 Linux x86_64용 패키지를 내려받아 `build/lambda.zip`을 생성 가능합니다.

```bash
python scripts/build_lambda.py
```

### AWS 리소스 설정

워크플로는 Lambda 코드만 업데이트합니다. 아래 목록은 AWS에서 별도로 설정할 리소스입니다.

- **Lambda:** Python 3.13 런타임, x86_64 아키텍처, 핸들러 `main.lambda_handler`
- **Lambda 실행 역할:** 자기 자신에 대한 `lambda:InvokeFunction`, 사용하는 버킷에 대한 `s3:GetObject`·`s3:PutObject`·`s3:DeleteObject`·`s3:ListBucket`, 알림 토픽 두 개에 대한 `sns:Publish`
- **배포용 액세스 키:** GitHub Actions가 사용하는 키. 대상 함수에 대한 `lambda:UpdateFunctionCode`·`lambda:GetFunctionConfiguration` 권한이 필요합니다.
- **EventBridge:** 한국 시간 00시와 12시에 호출. EventBridge Scheduler를 사용하면 대상 입력을 `{"scheduled_time": "<aws.scheduler.scheduled-time>"}`로 지정합니다.
- **API Gateway:** `POST /webhook/openai/text`와 `POST /webhook/openai/images`를 Lambda 프록시 통합으로 연결
- **SNS:** 성공·실패 알림을 받을 토픽. ARN을 `SNS_ON_SUCCESS_ARN`과 `SNS_ON_FAILURE_ARN`에 설정합니다. 백엔드 전송은 텍스트·이미지 단계마다 하지만 성공 알림은 마지막 단계가 끝난 뒤 단계별 상태 코드, 성공/실패 수, 합친 응답을 담아 한 번만 보냅니다. 뒤 단계가 재시도까지 모두 실패해도 앞 단계에서 등록된 결과는 성공으로 알립니다. 텍스트·이미지 단계를 거쳐 게시물이 모두 필터링되면 필터링된 건수를 담아 성공으로 알립니다. 새 게시물이 없는 정기 수집도 성공으로 알립니다. 백엔드가 4xx/5xx로 응답한 경우는 실패로 알립니다. 수집·추출에 실패한 게시물은 나머지 게시물의 전송 결과와 별도로 실패로 알립니다. 예외로 끝난 실행은 Lambda 재시도(기본 2회)까지 모두 실패했을 때 한 번만 알립니다. 재시도 횟수를 바꾸면 `src/services/notification.py`의 `MAX_INVOKE_ATTEMPTS`도 함께 수정합니다.
- **비동기 호출 대상:** 실패 시 대상만 `SNS_ON_FAILURE_ARN`과 같은 토픽으로 설정합니다. import 오류, 제한시간 초과, 메모리 부족, S3 장애처럼 코드에서 알릴 수 없는 실패를 받기 위한 것입니다. 성공 시 대상은 설정하지 않습니다.
- **실패 토픽의 구독 필터:** 코드에서 이미 알린 실패가 중복으로 오지 않도록, 구독의 필터 정책 범위를 메시지 본문(`MessageBody`)으로 하고 아래 정책을 설정합니다.

  ```json
  {
    "responsePayload": {
      "errorType": [{ "anything-but": ["NotifiedError"] }, { "exists": false }]
    }
  }
  ```

### OpenAI 웹훅 등록

`LAMBDA_API_GATEWAY_URL`이 설정되어 있으면 배치를 제출할 때 웹훅 엔드포인트의 등록 여부를 확인하고, 없으면 새로 등록합니다. 자동으로 등록된 엔드포인트의 서명 시크릿은 로그에 남기지 않으므로, OpenAI 대시보드에서 재발급해 `OPENAI_WEBHOOK_SECRET_TEXT`와 `OPENAI_WEBHOOK_SECRET_IMAGE`에 설정합니다.

## 🗂️ S3 저장 데이터

기본 설정을 기준으로 한 경로입니다. 시각은 모두 한국 시간입니다.

| 경로                                            | 내용                                         |
| ----------------------------------------------- | -------------------------------------------- |
| `collector_state.json`                          | 사이트별 마지막 수집 위치                    |
| `batch_contexts/{YYYYMMDDTHHMM}.json`           | 텍스트 배치의 게시물 정보와 처리 상태        |
| `batch_contexts/{YYYYMMDDTHHMM}_image.json`     | 이미지 배치의 게시물 정보와 처리 상태        |
| `batch_contexts/{YYYYMMDDTHHMM}_image_b64.json` | base64 재시도 배치의 게시물 정보와 처리 상태 |
| `batch_contexts/*.lock`                         | 처리 중인 배치의 잠금                        |
| `batch_contexts/pending_results/`               | 합쳐서 알릴 단계별 결과 (메일에 담으면 삭제) |
| `batch_contexts/failed_attempts/{요청 ID}.json` | 재시도 중인 실행의 실패 횟수 (끝나면 삭제)   |
| `logs/gpt_usage/{YYYY-MM-DD}/`                  | 요청별 토큰 사용량                           |
| `logs/backend_requests/{YYYY-MM-DD}/`           | 백엔드 요청 본문과 응답                      |

## ➕ 수집 사이트 추가

1. `src/parsers/`에 사이트의 파서를 작성합니다.
2. `src/sources/`에 `Source`를 상속한 클래스를 만들고 `collect()`와 `build_request()`를 구현합니다. 게시일을 알 수 있으면 `posted_date()`도 재정의합니다.
3. `src/sources/__init__.py`의 `SOURCES`에 등록합니다.

`name`은 수집 상태의 저장 키와 배치 요청 ID에 사용되므로 배포한 뒤에는 변경하지 않습니다.
