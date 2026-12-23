# Claude Opus 5.6 vs Opus 5.5 vs Pickle — S8~S11 분산 동시성 실전 대결

같은 문제 번들(`prompt-source-s8-s11.txt`, 35개 파일·64,316 bytes)과 같은 3라운드 프롬프트로
`claude.ai`의 Opus 5.6(기본 노력), Opus 5.6(최대 노력), Opus 5.5를 각각 별도 대화에서 풀게 하고,
**모든 응답 코드를 로컬에서 실제로 컴파일·실행(JUnit 5)해 채점**한 기록입니다.
모델의 "통과할 것입니다" 주장은 신뢰하지 않았고, 테스트 파일은 수정하지 않았습니다.

- 실험일: 2026-12-23 (KST), claude.ai Ultra 계정(웹 UI)
- 검증: Temurin JDK 21.0.13.1 · Gradle 8.14.3(컴파일) · JUnit Platform Console Launcher 1.12.2(실행)
- S8~S11 기준 커밋: `b509230`

## 1. 한눈에 보는 결과

| 트랙 | 모델 / 노력 | R1 시간 | R1 분량 | R1 점수 | R2 시간 | R2 분량 | R2 점수 | R3 시간 | R3 분량 |
| --- | --- | ---: | ---: | :---: | ---: | ---: | :---: | ---: | ---: |
| A | **Opus 5.6 / 중간(Standard)** | 5분 20초 | 52,108자 · 18파일 · 1,406줄 | **4/4** | 7분 50초 | 76,115자 · 23파일 · 2,013줄 | **4/4** | 약 7분 | 44,642자 · 간결판 11파일 |
| B | **Opus 5.6 / 최대(4× 사용량)** | 23분 27초 | 54,182자 · 18파일 · 1,418줄 | **4/4** | 25분 38초 | 77,828자 · 24파일 · 1,907줄 | **4/4** | 약 25분 | 41,262자 · 간결판 v3 |
| C | **Opus 5.5 / 중간** | 9분 20초 | 50,872자 · 19파일 · 1,240줄 | **4/4** | 13분 50초 | 79,406자 · 21파일 · 1,886줄 | **4/4** | 약 8분 30초 | 51,044자 |
| — | 기준선(buggy) | — | — | 0/4 | — | — | — | — | — |
| — | Pickle 참고 해법(`reference-fixes/`) | — | 11파일 | **4/4** | — | — | — | — | — |

- 세 모델 모두 **R1(1차 시도)에서 4/4 통과**했습니다. 이번 난이도(S8~S11)로는 Opus 5.5와 Opus 5.6의 "정확성" 차이가 드러나지 않았습니다.
- 차이는 **시간·분량·2차 강화 품질**에서 갈렸습니다.
  - Opus 5.6 최대 노력은 R1에 23분이 넘게 걸려(중간 노력의 약 4.4배) 같은 4/4를 냈습니다.
  - R2(5개 적대적 공격)에서 세 모델 모두 코드를 강화했고, 그 강화본도 전부 4/4로 로컬 통과했습니다.
- Pickle 참고 해법은 S8~S11을 3회 연속 재실행에서 매번 4/4(7~28초)로 통과했습니다(참고 해법 3회 재실행은 Gradle test, 28s/13s/9s).

> claude.ai 웹 UI에는 **Fast 모드가 노출되어 있지 않습니다**(모델 메뉴·노력 서브메뉴·설정 탭 확인, 노력 옵션은 낮음/중간/높음/엑스트라/최대). 그래서 "Standard vs Fast" 대신 **Opus 5.6 중간(기본)**과 **Opus 5.6 최대(4× 이상 사용량)**를 양 끝 트랙으로 두고 Opus 5.5 중간을 기준으로 비교했습니다.

## 2. 실험 방법

1. 첨부 번들: `build.gradle.kts`, `settings.gradle.kts`, `gradle.properties`, `application.yml` + `scenario8`~`scenario11` 전체 main/test 소스 35파일.
2. 각 트랙은 `claude.ai` 새 대화에서 모델/노력을 고른 뒤 같은 첨부 + 같은 R1 프롬프트를 전송.
3. **R1(초기 풀이)**: 버그 원인 설명 + 수정 파일 전체 drop-in 코드 1회 응답 요청.
4. **R2(적대적 리뷰, 같은 대화)**: 시계·노드 장애 / 커밋-응답 사이 크래시 / 풀 고갈·재시도 폭주 / 부분 롤백·오류 분류 / 경계 조건 동시성, 5개 공격에 대한 판정과 강화 v2 전체 코드 요청.
5. **R3(성능·복잡도 감사, 같은 대화)**: 지연·처리량·락/커넥션 점유 정량 추정, 10배 트래픽 시 붕괴 지점, 최소주의 단순화. (R3 코드는 검증하지 않음)
6. **로컬 검증**: 응답에서 수정 파일을 추출(경로/코드 블록 그대로) → 기준선 저장소 사본에 덮어쓰기 → `compileKotlin compileTestKotlin` → S8~S11 4개 테스트 클래스를 JUnit Console로 실행.
   - 샌드박스 프로세스 상한(256 pids) 때문에 S1~S7과 한 JVM에서 함께 돌리지 않고 S8~S11만 단일 JVM으로 실행했습니다.

## 3. 해법 비교 — 같은 문제, 다른 설계

| 시나리오 | A (Opus 5.6 중간) | B (Opus 5.6 최대) | C (Opus 5.5 중간) | Pickle 참고 해법 |
| --- | --- | --- | --- | --- |
| **S8** 펜싱 토큰 | 조건부 UPDATE `updateIfNewerToken` + 토큰 비교 `release(token)` — 락은 인메모리 | v1: 조건부 UPDATE + `release(token)` / v2: 락을 `distributed_locks` DB 행으로 옮겨 토큰까지 DB에서 발급 / v3: `@Version` 낙관적 락으로 14→5ms 단순화 | 조건부 UPDATE + `release(token)` + `tryAcquire` TTL을 `nanoTime` 단조시계로 | `fencing_token` 컬럼 + `updateIfNewerToken` + `StaleFencingTokenException` |
| **S9** 아웃박스 | 조건부 UPDATE claim + lease(회수), consumer `last_sequence < :newSequence`일 때만 전진 | v1: `PENDING→IN_FLIGHT` CAS + 30s lease / v2: DB 시계(`DatabaseClock`) + `claimVersion` 펜싱 + `attempts`/`DEAD` + 오버페치 셔플 + `FOR UPDATE SKIP LOCKED` 네이티브 | `findClaimable`(만료 lease 포함) + CAS claim + leaseOwner 확인 `markPublished`, consumer는 `findByIdForUpdate` 락 + 시퀀스 검사 | `claim(id, owner, leaseUntil)` 조건부 UPDATE + lease, `last_sequence` 검사, event_id unique |
| **S10** 사가 | PK INSERT claim + 보상(1회 전이) + 원자적 재고/포인트 UPDATE | v1: PK INSERT claim + 조건부 상태전이 / v2: `lease_version`·하트비트 이어받기 + `SagaStepGuard` + `COMPENSATING` 상태 영속화 + `recoverAbandonedSagas()` | PK INSERT claim + 상태 CAS + `IN_PROGRESS→COMPENSATING→COMPENSATED` + 원장 기준 보상 + single-flight `CompletableFuture` + 지수 백오프 | `insertClaim` native INSERT + `awaitResult` 폴링 + 멱등 보상(revoke→refund→release) + 유니크 제약 |
| **S11** 정산 배치 | keyset cursor + 항목별 트랜잭션 + 계좌 id 오름차순 락 | v1: keyset + 건별 트랜잭션 + 건별 락 / v2: 오류 분류(`isInfrastructureFailure`) + 지터 재시도 + 지연 항목 PENDING 유지 | keyset cursor + 건별 REQUIRES_NEW + 계좌 id 오름차순 + `isPoison` 분류 + 일시오류 3회 재시도 | `findPageAfter(status,lastId)` keyset + 커서 선전진 + 항목별 REQUIRES_NEW + id 오름차순 락 + FAILED 별도 트랜잭션 |

## 4. 분량·시간·사용량

- 응답 분량(innerText 길이): A 52,108 / B 54,182 / C 50,872자 (R1). R2: A 76,115 / B 77,828 / C 79,406자.
- 수정 파일 코드 줄 수(추출된 `.kt` 기준): A 1,406 → 2,013 / B 1,418 → 1,907 / C 1,240 → 1,886.
- claude.ai 주간 사용량(설정 → 사용량): 시작 **모든 모델 0%**, Track A 후 **1%**, 전체 완료 후 ****모든 모델 2%** (Fable 0%)** (Ultra 플랜, 초기화 12월 30일 오전 12:00, Fable 0% 유지).
- 최대 노력 트랙은 노력 선택 UI에 "최대 4× 이상 사용량"으로 표시됩니다.

## 5. 방법론 한계 (꼭 읽어 주세요)

1. **Fast 모드 미검증**: claude.ai 웹 UI에 Fast 모드가 없어 검증하지 못했습니다. 대신 최대 노력(확장 추론)을 대조 트랙으로 썼습니다.
2. **공개 저장소 열람 가능**: 이 저장소는 공개이고 `reference-fixes/`가 같은 커밋에 포함되어 있습니다. Track B(최대 노력)는 번들이 HEAD(`b509230`)와 일치하는지 확인하려고 저장소를 읽기 전용으로 clone했다고 밝혔고 `reference-fixes/` 내용은 열지 않았다고 주장했습니다. Track A/C는 저장소를 클론하지 않았다고 밝혔습니다. 모델이 참고 해법을 볼 수 있는 상태였던 점은 이번 비교의 한계입니다.
3. **1회 실행**: 모델 해법은 각 1회 실행 결과입니다(참고 해법만 3회 반복). S11류 테스트는 타이밍 의존(10ms sleep 등)이 있어 반복 실행 시 변동 가능성이 있습니다.
4. **R3 미검증**: R3(성능·복잡도 감사)의 정량 추정치는 모델의 자체 계산이며 로컬 측정이 아닙니다.
5. **환경**: H2 인메모리 · 단일 JVM · HikariCP pool 64. 실제 분산 DB의 격리 수준 차이는 반영되지 않았습니다.

## 6. 재현

```bash
# 기준선(버그) — S8~S11 모두 실패해야 정상
./gradlew test --tests "com.lab.concurrency.scenario8.*" --tests "com.lab.concurrency.scenario9.*" \
  --tests "com.lab.concurrency.scenario10.*" --tests "com.lab.concurrency.scenario11.*"

# 모델 해법 검증 예: Track A R1
cp -r claude-comparison/s8-s11/trackA-opus56-standard/round1/src/. src/
./gradlew test --tests "com.lab.concurrency.scenario8.*" ...   # (위와 동일 필터)
```

자세한 원자료(프롬프트·응답 길이·시간·실패 메시지·사용량 스크린샷)는 실험 작업 폴더의
`results-raw.md` / `verification.md`에 있습니다.
