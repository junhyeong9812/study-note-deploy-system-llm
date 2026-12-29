# study-note-deploy-system-llm

study-note 검색 시스템의 **로컬 LLM 계층**. GPU 서버에서 Ollama(qwen3:8b)를 돌리고,
그 앞에 얇은 FastAPI 래퍼를 세워 **프롬프트·모델·동시성 제어의 단일 출처**가 된다.
backend는 이 서버의 HTTP API만 알면 되고, 모델 교체·프롬프트 튜닝은 이 리포 배포만으로 끝난다.

## 구조

```
backend ──HTTP──▶ nginx :8000 ──▶ wrapper(blue 또는 green)   (LAN에 노출되는 유일한 포트는 nginx)
                    │  compose 내부 네트워크 (호스트 비노출)
                    ▼
                  ollama :11434   (GPU · OLLAMA_NUM_PARALLEL=2 로 동시 2건 추론)
```

- Ollama 포트를 호스트에 열지 않는 이유: backend가 프롬프트를 우회해 직접 치는 경로를 막아
  "프롬프트는 이 리포가 소유한다"를 구조로 강제.
- 큐를 직접 만들지 않는다 — 직렬화는 Ollama 내부 큐가, 래퍼는 **넘치면 즉시 거절**(세마포어)만.

## API

모든 업무 응답은 봉투로 정규화된다 — `success` 플래그 하나로 분기하면 된다.

| 메서드·경로 | 역할 | 성공 | 실패(코드) |
|---|---|---|---|
| `POST /rewrite` | 사용자의 검색어를 **검색엔진이 잘 찾는 형태로 변환** — 핵심 키워드, 영↔한 대응어, 어느 주제/문서종류를 뒤질지. 답을 만들지 않는다 | 200 | 503 busy·upstream·upstream_timeout / 422 schema_violation·invalid_request |
| `GET /health` | Ollama 도달 + 모델 존재 확인. 봉투 없음(docker healthcheck 계약) | 200 | 503 |

```jsonc
// POST /rewrite  요청 (본문 request_id 는 옛 backend 호환 — 로그의 ID 는 머리글 X-Request-Id 가 정본, 아래 "로그와 요청 ID")
{ "request_id": "req-123", "query": "낙관적 락이랑 비관적 락 차이" }
// 응답
{ "success": true, "data": {
    "intent": "낙관적 락과 비관적 락의 차이 비교",
    "keywords": ["낙관적 락", "비관적 락"],
    "expanded": ["optimistic locking", "pessimistic locking"],
    "filters": { "topic": "db-engine-lab", "doc_kind": "question" } } }
// 거절 예
{ "success": false, "error": { "code": "busy", "retry_after": 2 } }
```

`GET /health` 의 본문은 `{status, model, components}` 다. 최상위 `status`(`ok` · `model_missing` · `ollama_unreachable`)와 `model`, 상태 코드(정상만 200, 그 밖은 503)는 Docker healthcheck · 알림 서버의 감시 · 배포의 헬스 확인이 읽는 그대로다. `components.ollama` 는 의존(Ollama `/api/tags` 한 번, 기한 2초)의 칸이다:

```jsonc
{ "status": "ok", "model": "qwen3:8b",
  "components": { "ollama": { "status": "UP", "took_ms": 12 } } }
```

- `status` 는 `UP` · `DOWN`. `took_ms` 는 그 확인의 걸린 시간(단조 시계 · 정수 ms)이고, 응답을 받지 못했으면 `null`.
- `detail` 은 정상일 때 없고, 고정 낱말 넷 가운데 하나다: `model_missing`(답했으나 모델 없음) · `timeout`(시간 초과) · `unreachable`(그 밖의 전송 오류 — 응답 없음) · `invalid_response`(4xx · 5xx · 깨진 JSON · 예상 밖의 꼴 — 응답은 받았으므로 `took_ms` 는 정수). 예외의 글 · 주소 · 응답의 내용은 싣지 않는다.
- 모델 없음은 `UP`(연결됨)이고 최상위 `status` 가 `model_missing` 이다.

## 실행

```bash
# 무중단 배포 구성: 래퍼는 두 자리(wrapper-blue·wrapper-green) 중 하나만 뜨고 nginx 가 그쪽으로 보낸다.
# 이름 없이 `docker compose up -d` 를 하면 ollama 와 nginx 만 뜬다(자리는 이름을 지정해야 뜬다).
# 처음 올릴 때: nginx 가 읽는 활성 디렉토리를 먼저 만든다(서버에만 있고 git 에 없다).
mkdir -p deploy/active
cp deploy/nginx/nginx.conf deploy/active/nginx.conf
cp deploy/nginx/upstream-blue.conf deploy/active/upstream.conf
docker compose up -d --build ollama wrapper-blue nginx
docker exec llm-ollama ollama pull qwen3:8b   # 최초 1회 (5.2GB)
curl -s localhost:8000/health                  # {"status":"ok",...} 이면 준비 완료
```

| env | 기본 | 의미 |
|---|---|---|
| `MODEL` | qwen3:8b | 서빙 모델 (요청이 모델을 지정할 수 없다) |
| `MAX_INFLIGHT` | 2 | 동시 처리 상한 — 초과 시 /rewrite 는 대기 없이 503, /chat(이벤트 형식)은 대기열 |
| `CHAT_MAX_WAITING` | 8 | 채팅 대기열 길이 상한 — 초과는 `queue_full` |
| `CHAT_WAIT_TIMEOUT_S` | 60 | 채팅 대기 시간 상한 — 초과는 `queue_timeout` |
| `CHAT_QUEUE_HEARTBEAT_S` | 10 | 대기 중 `queued` 재전송 간격(프록시 무응답 타임아웃 방지) |
| `REWRITE_TIMEOUT_S` | 5 | 요청 단위 총예산(재시도 포함) |
| `LOG_REDIS_URL` | (비움) | 로그 중앙 큐. 비우면 stdout만 |

## 로그와 요청 ID

로그 한 줄은 `<추적의 ID>:<서버 이름>:<내용>` 이다. 추적의 ID 는 `/rewrite` · `/chat` 의 처음에 한 번 정하고, 그 요청의 모든 줄(재시도 줄 포함)에 같은 값을 쓴다. 꼴은 `[A-Za-z0-9_-]{1,64}` 를 문자열 전체로 본다(끝의 줄바꿈 · `:` · 공백 · 그 밖의 글자는 꼴이 틀림).

1. 머리글 `X-Request-Id`(이름은 대소문자 무관)가 꼴에 맞으면 그 값.
2. 아니면 본문 `request_id` 가 꼴에 맞을 때 본문의 값(머리글을 싣지 않는 옛 backend 호환).
3. 둘 다 못 쓰면 16진수 소문자 32자를 새로 만든다. 빈 머리글은 "없음"이 아니라 "꼴이 틀림"이다.

머리글과 본문이 어긋나면 그 요청의 첫 줄로 WARNING 한 줄을 남긴다(요청마다 한 번, ID 자리는 위에서 고른 값):

```
<추적의 ID>:llm-wrapper:request id mismatch: header=<ok|invalid|absent> body=<본문 값|invalid>
```

- `header=ok` 머리글이 꼴에 맞음 · `invalid` 있지만 꼴이 틀림 · `absent` 머리글 없음. `body=` 뒤는 본문이 꼴에 맞으면 그 값, 아니면 `invalid`.
- 경고가 없는 경우는 둘뿐이다: 머리글이 꼴에 맞고 본문과 같을 때, 머리글이 없고 본문이 꼴에 맞을 때.
- 경고 줄은 서버의 로그(stdout)에만 남는다 — 중앙 로그(Redis)에는 가지 않는다. 그 요청의 다른 줄은 지금처럼 추적의 ID 로 Redis 에 간다. 까닭: 경고가 Redis 를 기다리거나 전송의 줄을 늘리지 않게.
- 꼴이 틀린 머리글 · 본문의 글자는 로그 어디에도 싣지 않는다. 본문의 검증(길이 1~64)은 그대로라서 꼴이 틀린 본문도 지금처럼 받는다.
- 싣지 않는 것: 응답 머리글로 ID 를 돌려주지 않고(nginx 의 몫), Ollama 호출에도 싣지 않는다. `/health` · `/admin/drain` 의 로그는 고정 낱말 `health` · `drain` 그대로다.
- **배포의 전제**: 통신 규약의 nginx 설정이 붙으면 이 서버 앞의 nginx 는 머리글이 없을 때 새 값을 늘 싣는다(지금의 `deploy/nginx` 는 아직 싣지 않는다). 그래서 llm 호출에 머리글을 싣는 backend 가 **먼저** 배포돼야 한다. 그 전에는 모든 요청에 `header=ok body=<backend 의 ID>` 경고가 남고, 로그의 ID 가 backend 의 로그와 달라진다.

## 테스트 / 문서

- 테스트: `cd wrapper && pip install -r requirements-dev.txt && python run_tests.py` — 기존 테스트를 먼저, 새 테스트(`test_incident_*.py`)를 파일마다 다른 프로세스로 돌린다 · `src/app` ↔ `src/test` 미러
- PR 검사: `main` 을 향한 PR 을 열거나 새로 push 하거나 PR 의 대상 브랜치를 `main` 으로 바꾸면 `.github/workflows/pr-check.yml` 이 `docker build --target test wrapper` 를 돈다 — 배포 때 ci-cd agent 가 도는 테스트와 같은 명령이다. 모든 PR 에서 돌고(경로 필터 없음), 같은 PR 의 새 push 는 앞선 실행을 취소한다. job 이름 `test` 가 `main` 보호 규칙의 필수 검사 이름이 되므로 바꾸면 규칙도 함께 바꾼다. 검사가 흔들려 빨강이면 그 실행의 "Re-run failed jobs" 로 다시 돌린다.
  - 한계: `pull_request` 는 PR 이 가져온 워크플로 파일로 돈다 — PR 이 `.github/workflows/` 를 바꿨으면 초록을 그대로 믿지 말고 그 변경을 사람이 읽는다(그 PR 이 검사 자체를 바꿨을 수 있다). 병합 뒤 서버의 배포도 같은 테스트를 다시 돌고 실패하면 배포하지 않는다 — 그 테스트가 잡는 결함은 `main` 에 들어가도 운영으로는 가지 않는다.
  - 명령은 배포 때와 같지만 의존성은 러너에서 매번 새로 받는다(서버는 이미지 층의 캐시를 쓴다) — 그래서 코드가 그대로인데 검사만 빨강일 수 있다. 다시 돌려도 빨강이면 테스트 출력에서 의존성의 판이 바뀌었는지부터 본다.
- `main` 의 보호: 저장소의 ruleset `main 보호`가 걸려 있다 — `main` 에는 PR 을 거쳐야 들어가고, 검사 `test`(GitHub Actions 가 낸 것)가 통과해야 병합된다. 승인 리뷰는 요구하지 않고 "브랜치가 최신이어야 함"도 끈다. 검사가 도는 중이거나 빨강인 PR 은 `gh pr merge` 가 거절한다.
  - 저장소 관리자는 우회할 수 있다(`gh pr merge --admin` · 관리자의 직접 push 는 경고만 뜨고 들어간다) — 급할 때의 출구이지 평소의 길이 아니다.
  - 보기: `gh api repos/<owner>/<repo>/rulesets` · 끄기: `gh api -X DELETE repos/<owner>/<repo>/rulesets/<id>`(다시 켜려면 같은 꼴로 새로 만든다). 워크플로 파일을 지울 때는 **규칙을 먼저 끈다** — 반대로 하면 필수 검사가 보고되지 않아 병합이 막힌다.
- 설계 결정: `docs/design/wrapper-api.md` (D1~D9) · 검증 이연 항목: `docs/design/implementation-verification.md`
- 트러블슈팅: `docs/troubleshooting/qwen3-thinking-runaway.md` — thinking 폭주로 전 요청 타임아웃 났던 건

## 무중단 배포와 대기열 인계

배포는 ci-cd agent 가 한다: 비어 있는 자리에 새 버전을 띄워 헬스를 확인한 뒤 nginx 대상을 바꾼다. 절차·수동 조작은 ci-cd 저장소 README 의 "무중단 배포" 절을 따른다.

- 전환 뒤 agent 가 구 버전에 `POST /admin/drain`(자리의 127.0.0.1 포트)을 보낸다. nginx 는 `/admin/` 을 밖으로 넘기지 않는다.
- 정리를 시작한 래퍼는 **생성 중인 답은 끝까지** 내보내고, **아직 시작하지 않은 질문**에는 `{"type":"retry"}` 한 줄을 보낸 뒤 연결을 닫는다(대기자는 순번대로 0.2초 간격). 새 질문도 받지 않고 `retry` 로 돌려보낸다.
- `retry` 를 받은 backend 는 같은 질문을 다시 보낸다(한 질문당 최대 2회). 새 버전이 받아 줄을 다시 세운다.
- **배포 순서**: `retry` 를 이해하는 backend 가 먼저 나가 있어야 한다. 그렇지 않으면 구 backend 가 `retry` 를 모르는 줄로 버리고 대기 중이던 질문이 오류로 끝난다.
- 정리는 되돌릴 수 없다. 정리를 시작한 래퍼를 손으로 다시 활성 자리로 돌리려면 그 컨테이너를 재기동한다.
- 접속 기록(nginx — 루트 프로젝트 `docs/cross-cutting/plans/2026-11-25/traffic-map/communication-protocol.md` 3절): 요청마다 표준 출력에 JSON 한 줄(14칸, `service` 는 `llm-wrapper`). 접속 주소 · 쿼리 문자열 · 리퍼러 · User-Agent · 쿠키 · 인증 머리글은 싣지 않고, 경로는 첫 `?` 앞 1024자까지다. 오류 기록은 표준 오류(주소가 든다 — 수집하지 않는다). 도커 로그는 10MB × 3 으로 묶는다.
  - 요청 ID(`X-Request-Id`): 사설 대역 · 루프백에서 온 꼴(`^[A-Za-z0-9_-]{1,64}$`) 맞는 값만 믿고, 아니면 nginx 가 새로 만들어 앱에 넘기고 응답 머리글로 돌려준다. 호출자(`X-Caller-Service`)도 사설 대역의 아는 이름만 그대로, 나머지는 `outside` 로 덮어써 넘긴다 — 지도 표시용이지 인증이 아니다.
  - 배포: 이 변경을 병합 · 배포한 뒤 서버에서 한 번 `docker compose up -d --force-recreate nginx` 로 nginx 컨테이너를 다시 만든다(설정이 이미 반영된 서버에서는 그냥 `up -d` 가 다시 만들지 않는다). 다시 만드는 수 초 동안 연결이 끊기고, 열려 있던 긴 연결(채팅 스트림 · SSE)도 끊긴다 — 쓰는 사람이 없는 때에 한다. 다시 만들면 (가) 로그 크기 제한(10MB × 3)이 그때 걸린다(설정 복사 · reload 로는 걸리지 않는다) (나) 이전 형식으로 쌓인 접속 기록(방문자 주소 · 쿼리가 든 줄)이 컨테이너의 로그와 함께 지워진다 (다) reload 뒤 옛 워커가 끝날 때까지(`worker_shutdown_timeout`) 쓰던 옛 형식의 줄도 로그와 함께 지워진다 (라) 포트의 IPv4 묶기도 이때 반영된다 — **엣지가 IPv6 로 붙고 있으면 끊기므로 먼저 확인한다**.
