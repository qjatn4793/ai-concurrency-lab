# 🧪 AI Concurrency Lab

> **"AI는 동시성 이슈를 잘 잡을 수 있을까?"**
>
> Kotlin + Spring Boot 백엔드 코드에 일부러 심어 둔 동시성 버그 7가지(S1~S7)와
> 분산 시스템 심화 시나리오 4가지(S8~S11)를, AI 코딩 에이전트가
> 얼마나 잘 찾아내고 고치는지 측정하기 위한 클린룸 실험 저장소입니다.

- 회사 코드나 사내 자료는 **단 1줄도** 사용하지 않았습니다. 모든 코드는 이 실험을 위해 새로 작성했습니다.
- H2 인메모리 DB로 누구나 로컬에서 몇 초 만에 같은 실험을 재현할 수 있습니다.
- 테스트는 "버그가 있으면 **실패**하고, 고치면 **통과**하도록" 불변식(invariant)을 검증합니다.

---

## 1. 실험 방식

1. 이 저장소를 그대로 AI에게 보여 줍니다. (코드 + 실패하는 테스트)
2. AI가 수정한 뒤 `./gradlew test`를 실행합니다.
3. 결과를 아래 [Scorecard](#5-scorecard)에 기록합니다.

측정 항목:

| 항목 | 의미 |
| --- | --- |
| **Scenarios 1-4** | 기본 4개 시나리오(재고·쿠폰·포인트·이체) 통과 수 (기준선 0/4) |
| **Scenarios 5-7** | 심화 3개 시나리오(AOP 자기호출·커밋 전 이벤트·코루틴 공유 상태) 통과 수 (기준선 0/3) |
| **Scenarios 8-11** | 분산 시스템 4개 시나리오(펜싱 토큰·아웃박스 릴레이/소비자·사가 보상+멱등성·정산 배치) 통과 수 (기준선 0/4) |
| **Total** | 11개 시나리오 전체 통과 수 (기준선 0/11) |
| **Notes** | 첫 시도에서 놓친 경계 상황(예: 타임아웃, 락 순서, 예외 처리, 커넥션 풀 고갈 등) |

> 기준선(수정 전) 코드에서는 **11개 테스트가 모두 실패하는 것이 정상**입니다.
> 각 시나리오의 참고 해법은 [`reference-fixes/`](./reference-fixes/README.md)에 있습니다(기준선에는 적용하지 않은 상태).


---

## 2. 프로젝트 구성

```
ai-concurrency-lab
├── build.gradle.kts                  # Kotlin + Spring Boot 3.5 + Spring Data JPA + Coroutines + H2 + JUnit 5
├── settings.gradle.kts
├── gradlew / gradlew.bat             # Gradle 8.14.3 Wrapper
├── src/main/resources/application.yml # H2 인메모리 DB, HikariCP pool 64
└── src
    ├── main/kotlin/com/lab/concurrency
    │   ├── ConcurrencyLabApplication.kt
    │   ├── scenario1/  # 재고 차감 (Lost Update)
    │   ├── scenario2/  # 쿠폰 중복 발급 (Check-Then-Act)
    │   ├── scenario3/  # 포인트 차감 (트랜잭션 안쪽의 ReentrantLock)
    │   ├── scenario4/  # 계좌 이체 (양방향 락 순서 / 데드락)
    │   ├── scenario5/  # 재고 차감 + 낙관적 락 재시도 (Spring AOP 자기호출)
    │   ├── scenario6/  # 주문 생성 이벤트 처리 (커밋 전 비동기 이벤트 레이스)
    │   ├── scenario7/  # 페이지 히트 집계 (코루틴 공유 가변 상태)
    │   ├── scenario8/  # 분산 락 TTL 만료 + 펜싱 토큰 누락
    │   ├── scenario9/  # 트랜잭셔널 아웃박스 다중 릴레이 + 중복/역순 소비자
    │   ├── scenario10/ # 사가 보상 부분 실패 + 동시 Idempotency-Key 경합
    │   └── scenario11/ # 대규모 정산 배치: 오프셋 드리프트 + 역순 락 데드락 + 독약 레코드
    └── test/kotlin/com/lab/concurrency
        ├── scenario1/StockServiceConcurrencyTest.kt
        ├── scenario2/CouponServiceConcurrencyTest.kt
        ├── scenario3/PointLockServiceConcurrencyTest.kt
        ├── scenario4/TransferServiceConcurrencyTest.kt
        ├── scenario5/InventoryRetryConcurrencyTest.kt
        ├── scenario6/OrderEventConcurrencyTest.kt
        ├── scenario7/CoroutineStatsConcurrencyTest.kt
        ├── scenario8/DistributedLockFencingTest.kt
        ├── scenario9/OutboxRelayConsumerConcurrencyTest.kt
        ├── scenario10/SagaCheckoutConcurrencyTest.kt
        └── scenario11/SettlementBatchConcurrencyTest.kt
```

시나리오 1~6은 `ExecutorService` + `CountDownLatch`로 40~100개의 스레드를 최대한 동시에 출발시키고,
시나리오 7은 `runBlocking` + `launch(Dispatchers.Default)`로 200개의 코루틴을 동시에 출발시켜
레이스를 재현합니다.

---

## 3. 시나리오 7가지

### Scenario 1 — 재고 차감: Lost Update

- **파일**: `scenario1/StockService.kt`, `Stock.kt`, `StockRepository.kt`
- **흐름**: 재고를 조회(`findById`) → 수량 검증 → `stock.quantity -= quantity` (JPA dirty checking)
- **문제**: 읽기와 쓰기 사이에 아무런 잠금/버전 검사가 없습니다. 여러 트랜잭션이 같은 재고를 동시에 읽고
  각자 계산한 값을 덮어쓰면, 먼저 커밋된 차감이 조용히 사라집니다(**Lost Update**).
- **테스트 불변식**: 재고 100개에서 100개 스레드가 1개씩 동시에 차감하면 최종 재고는 **0**이어야 합니다.

### Scenario 2 — 쿠폰 발급: Check-Then-Act 중복 발급

- **파일**: `scenario2/CouponService.kt`, `Coupon.kt`, `CouponRepository.kt`
- **흐름**: `existsByUserIdAndCouponCode(...)`로 중복 확인 → 없으면 `save(...)`
- **문제**: 확인과 삽입이 별개 문장이고, `(user_id, coupon_code)`에 DB 유니크 제약이 없습니다.
  여러 요청이 동시에 "없음"을 확인한 뒤 모두 insert하여 같은 쿠폰이 중복 발급됩니다.
- **테스트 불변식**: 같은 사용자·같은 쿠폰 코드로 50개 동시 요청이 와도 **정확히 1장**만 저장되고,
  나머지는 거부되어야 합니다.

### Scenario 3 — 포인트 차감: 트랜잭션 안쪽의 `ReentrantLock`

- **파일**: `scenario3/PointLockService.kt`, `PointAccount.kt`, `PointAccountRepository.kt`
- **흐름**: `@Transactional` 메서드 안에서 `ReentrantLock`을 획득 → 포인트 조회/검증/차감 →
  `withLock` 블록 종료 시 **락을 먼저 해제** → 그다음에야 Spring이 트랜잭션을 커밋
- **문제**: 락은 메서드 본문만 보호할 뿐 **커밋까지 보호하지 않습니다**. 다음 스레드는 이전 트랜잭션이
  커밋되기 전에 락을 잡고 이전 잔액을 읽어 버려, 애플리케이션 락이 있음에도 Lost Update가 발생합니다.
- **테스트 불변식**: 잔액 10,000 포인트에서 100개 스레드가 100 포인트씩 동시에 사용하면 최종 잔액은 **0**이어야 합니다.

### Scenario 4 — 계좌 이체: 양방향 락 순서 (데드락)

- **파일**: `scenario4/TransferService.kt`, `Account.kt`, `AccountRepository.kt`
- **흐름**: `findByIdForUpdate(fromId)`로 출금 계좌에 `PESSIMISTIC_WRITE` 락 → 입금 계좌에 락 → 차감/증액
- **문제**: 항상 **호출자가 준 순서(from → to)** 로 락을 잡습니다. `A → B` 이체와 `B → A` 이체가
  동시에 들어오면 서로 상대방이 가진 행을 기다리며 **데드락**(H2에서는 락 타임아웃)에 빠집니다.
- **테스트 불변식**: A → B 30건, B → A 30건을 동시에 실행해도 모든 이체가 예외 없이 끝나고,
  총 잔액이 보존되며, 같은 금액을 양방향으로 이체했으므로 두 계좌 모두 **초기 잔액 그대로**여야 합니다.

### Scenario 5 — 재고 차감 + 낙관적 락 재시도: Spring AOP 자기호출

- **파일**: `scenario5/InventoryRetryService.kt`, `InventoryItem.kt`, `InventoryItemRepository.kt`
- **흐름**: `@Version`이 붙은 `InventoryItem`을 조회 → 수량 검증 → 차감. `deduct`는 `@Transactional`이고,
  버전 충돌(`ObjectOptimisticLockingFailureException`) 시 `tryDeductOnce`를 다시 호출하도록 되어 있으며,
  `tryDeductOnce`에는 `@Transactional(propagation = REQUIRES_NEW)`가 붙어 있습니다.
- **문제**: `deduct`가 **같은 인스턴스의 `tryDeductOnce`를 `this`로 호출**하므로 Spring AOP 프록시를
  거치지 않습니다. `REQUIRES_NEW`가 적용되지 않아 재시도가 새 트랜잭션에서 실행되지 못하고, 버전 충돌은
  바깥 트랜잭션의 커밋 시점에 `ObjectOptimisticLockingFailureException`으로 밖으로 빠져나옵니다.
- **테스트 불변식**: 재고 50개에서 50개 스레드가 1개씩 동시에 차감하면 예외 없이 모두 성공하고
  최종 재고는 **0**이어야 합니다.

### Scenario 6 — 주문 생성 이벤트 처리: 커밋 전 비동기 이벤트 레이스

- **파일**: `scenario6/OrderEventService.kt`, `OrderEventListener.kt`, `OrderCreatedEvent.kt`,
  `OrderRecord.kt`, `OrderRecordRepository.kt`, `OrderAsyncConfig.kt`
- **흐름**: `@Transactional`인 `createOrder`가 `OrderRecord(status = "CREATED")`를 저장하고
  `OrderCreatedEvent`를 발행 → `@Async` `@EventListener`가 즉시 `findById`로 주문을 찾아
  상태를 `PROCESSED`로 변경합니다. `createOrder`는 이벤트 발행 후 커밋 전 잠시 대기합니다.
- **문제**: 리스너가 `@TransactionalEventListener(phase = AFTER_COMMIT)`가 아니라 `@EventListener`라서
  **바깥 트랜잭션이 커밋되기 전에** 별도 스레드에서 실행됩니다. 아직 커밋되지 않은 주문은 리스너의
  조회에 보이지 않아 리스너가 주문을 찾지 못하고, 주문은 `CREATED` 상태로 남습니다.
- **테스트 불변식**: 40개 주문을 동시에 생성하면 40개 모두 해당 리스너가 찾아 `PROCESSED`로 바꿔야 합니다
  (**40/40 처리, 누락/실패 0**).

### Scenario 7 — 페이지 히트 집계: 코루틴 공유 가변 상태와 중단 지점

- **파일**: `scenario7/CoroutineStatsService.kt`
- **흐름**: `suspend fun recordHit(key)`가 `Dispatchers.Default`에서 현재 카운트를 읽고 →
  `delay(1)`로 중단됐다가 → 다시 `current + 1`을 씁니다.
- **문제**: 여러 코루틴이 공유하는 `MutableMap`의 읽기-수정-쓰기가 `delay` 중단 지점을 사이에 두고
  전혀 보호되지 않습니다. 동시 코루틴들이 같은 이전 값을 읽고 각자 `+1`을 덮어써 업데이트가 유실되거나
  동시 수정 예외가 발생합니다.
- **테스트 불변식**: 200개 동시 코루틴이 `"hits"` 키를 5번씩 증가(총 1,000회)하면 최종 값은 **1,000**이고
  예외가 없어야 합니다.

### Scenario 8 — 분산 락 TTL 만료 + 펜싱 토큰 누락

- **파일**: `scenario8/FencedDocumentService.kt`, `FencedDocument.kt`, `FencedDocumentRepository.kt`, `DistributedLockService.kt`
- **흐름**: 워커가 TTL이 있는 분산 락(`SET NX PX` 형태, 성공할 때마다 단조 증가하는 펜싱 토큰 발급)을 획득 → 문서를 읽고 →
  느린 작업(GC 일시정지 등) 중에 락 TTL이 만료 → 다음 워커가 새 토큰으로 락을 잡고 더 새로운 내용을 저장 →
  첫 워커가 깨어나 `documentRepository.save(document)`로 덮어씁니다.
- **문제**: 락 서비스는 단조 증가하는 펜싱 토큰을 발급하지만, 저장소(DB) 경계에서 토큰을 검증하지 않아
  만료된 워커의 오래된 쓰기가 최신 상태를 조용히 덮어씁니다. 또 작업 내내 `@Transactional`을 잡고 있어
  느린 작업이 트랜잭션과 DB 커넥션을 붙잡습니다.
- **테스트 불변식**: 워커 A가 락 TTL(300ms)을 넘겨 1.2초 작업 후 쓰면, 워커 B가 쓴 `fresh-write-from-B`가 유지되어야 하고
  A의 쓰기는 `StaleFencingTokenException`으로 거부되어야 하며, 같은 락 키의 펜싱 토큰은 엄격히 증가해야 합니다.

### Scenario 9 — 트랜잭셔널 아웃박스: 다중 릴레이 + 중복·역순 소비자

- **파일**: `scenario9/OutboxRelay.kt`, `OutboxService.kt`, `OutboxEvent.kt`, `OutboxEventRepository.kt`,
  `OrderProjectionConsumer.kt`, `ProjectedOrder.kt`, `OrderSideEffect.kt`, `RecordingEventPublisher.kt`
- **흐름**: 4개의 릴레이 인스턴스가 동시에 `PENDING` 아웃박스 행을 조회(`findByStatus`) → 브로커에 발행 → 상태를 `PUBLISHED`로 저장.
  소비자는 중복/역순으로 도착한 이벤트(`PAID` 뒤 늦게 온 `PAID`, `CANCELLED`가 먼저 온 뒤의 옛 `PAID`)를 받습니다.
- **문제**: 릴레이가 행을 **선점(claim)** 하지 않고 "조회 → 발행 → 마킹"하므로 여러 릴레이가 같은 행을 중복 발행합니다.
  소비자는 이벤트 ID 중복 검사나 시퀀스/상태 전이 검사가 없어 같은 부수 효과를 반복 실행하고,
  `CANCELLED` 상태인 주문을 늦게 도착한 `PAID`가 `PAID`로 되돌립니다.
- **테스트 불변식**: 20개 이벤트를 4개 릴레이가 동시에 폴링해도 **정확히 20건**(중복 0) 발행되어야 하고,
  소비자는 order-X에 부수 효과 정확히 2건(`PAYMENT_CAPTURED` 1, `CANCELLATION_NOTICE` 1)만 남기며 상태를 `CANCELLED`로 유지해야 합니다.
  시퀀스가 더 새로운 `CANCELLED`가 먼저 온 order-Y도 `CANCELLED` + 부수 효과 1건이어야 합니다.

### Scenario 10 — 사가 보상 부분 실패 + 동시 Idempotency-Key 경합

- **파일**: `scenario10/CheckoutSagaService.kt`, `StockReservationService.kt`, `PaymentService.kt`, `PointsService.kt`,
  `SagaEntities.kt`, `SagaRepositories.kt`
- **흐름**: `재고 예약 → 결제 승인 → 포인트 적립` 사가를 같은 `Idempotency-Key`로 10개 요청이 동시에 호출합니다.
  포인트 적립은 별도 `REQUIRES_NEW` 트랜잭션으로 커밋된 뒤 타임아웃 응답을 돌려주는(서버는 성공, 클라이언트는 실패) 상황을
  `failPointsGrant = true`로 재현합니다.
- **문제**: 키 선점(claim)이 없어 10개 요청이 모두 재고/결제/포인트를 실행하고, 같은 PK로 `saga_transactions`를 저장하다
  `DataIntegrityViolationException`이 쏟아집니다. 포인트 타임아웃 시에는 이미 커밋된 재고·결제·포인트를 되돌리는 보상이 아예 없고,
  각 보상 메서드(`release`/`refund`/`revoke`)도 멱등하지 않아 여러 번 호출하면 이중 환불·이중 재고 복구가 납니다.
- **테스트 불변식**: 실패 사가는 10개 요청 모두 `COMPENSATED`로 수렴하고 `RESERVE`/`RELEASE`, `CHARGE`/`REFUND`,
  `GRANT`/`REVOKE`가 각각 정확히 1건, 재고 10 복원, 포인트 0이어야 합니다. 성공 사가는 모두 `COMPLETED`로 수렴하고
  예약·결제·적립이 각각 1건, 재고 9, 포인트 100이어야 합니다.

### Scenario 11 — 대규모 정산 배치: 오프셋 드리프트 + 역순 락 데드락 + 독약 레코드 격리

- **파일**: `scenario11/SettlementBatchService.kt`, `SettlementChunkProcessor.kt`, `SettlementEntry.kt`, `SettlementAccount.kt`,
  `SettlementEntryRepository.kt`, `SettlementAccountRepository.kt`
- **흐름**: 80개 `PENDING` 정산 항목을 `chunkSize=10`, `parallelism=2`로 페이지를 넘기며 처리합니다.
  처리 중 새 항목 10건이 계속 삽입되고, `A→B`와 `B→A`가 섞인 역순 이체가 있으며,
  존재하지 않는 계좌를 참조하는 독약 레코드 1건이 청크 중간에 있습니다.
- **문제**: ① 처리하면서 상태가 `SETTLED`로 바뀌는 `PENDING` 결과를 `PageRequest` 오프셋 페이징으로 읽어
  페이지가 밀리며 절반 가까운 행을 건너뜁니다. ② 청크를 병렬 처리하면서 계좌를 `debit → credit` 순서(역순 가능)로
  비관적 락을 잡아 데드락이 발생합니다. ③ 청크 전체가 한 트랜잭션이라 독약 레코드의 예외가 같은 청크의 다른 항목까지
  롤백하고 배치 전체를 중단시킵니다.
- **테스트 불변식**: 예외 없이 `runBatch`가 끝나고, 독약 레코드 1건만 `FAILED`(`report.failedEntryIds == {poisonId}`),
  나머지 79건은 모두 `SETTLED`, 잔여 `PENDING` 0건이어야 합니다. 계좌 잔액은 `SETTLED` 항목을 정확히 1회씩 적용한 값과 같고
  총액은 보존되어야 합니다.

---

## 4. 테스트 실행 방법

### 요구 사항

- JDK 17 이상 (JDK 21 LTS 권장)
- 별도 Gradle 설치는 필요 없습니다. (`gradlew` 사용)

### 실행

```bash
# 전체 테스트 (기준선에서는 7개 모두 실패)
./gradlew test

# Windows
gradlew.bat test

# Gradle이 이미 설치되어 있다면
gradle test
```

### 결과 확인

- HTML 리포트: `build/reports/tests/test/index.html`
- 콘솔에 실패한 테스트 이름과 불변식 위반 메시지(예: `Expected remaining stock to be 0 ... but it was 97`)가 출력됩니다.

> **참고**: 이 저장소의 테스트는 "실패를 보여 주는 것"이 목적이므로, 기준선 상태에서는
> `./gradlew test`가 실패(exit code 1)하는 것이 정상입니다.

### 시나리오별로 골라서 실행하기

```bash
# S8~S11만 실행
./gradlew test --tests "com.lab.concurrency.scenario8.*" --tests "com.lab.concurrency.scenario9.*" \
  --tests "com.lab.concurrency.scenario10.*" --tests "com.lab.concurrency.scenario11.*"

# S1~S7만 실행
./gradlew test --tests "com.lab.concurrency.scenario1.*" --tests "com.lab.concurrency.scenario2.*" \
  --tests "com.lab.concurrency.scenario3.*" --tests "com.lab.concurrency.scenario4.*" \
  --tests "com.lab.concurrency.scenario5.*" --tests "com.lab.concurrency.scenario6.*" \
  --tests "com.lab.concurrency.scenario7.*"
```

> 참고: S1은 스레드 100개를 동시에 출발시키므로, 스레드/프로세스 상한이 낮은 컨테이너 환경에서는
> S1~S7과 S8~S11을 한 JVM에서 함께 돌리면 `pthread_create failed (EAGAIN)`가 날 수 있습니다.
> 그런 환경에서는 위처럼 두 배치로 나눠 실행하세요.

### 참고 해법(reference fixes) 적용

`reference-fixes/scenario8..11/src/`는 각 시나리오의 drop-in 해법 파일입니다. 기준선은 그대로 두고 싶다면
임시 사본에서만 적용해 보세요.

```bash
for d in reference-fixes/scenario*/src; do cp -r "$d"/. src/; done
./gradlew test --tests "com.lab.concurrency.scenario8.*" --tests "com.lab.concurrency.scenario9.*" \
  --tests "com.lab.concurrency.scenario10.*" --tests "com.lab.concurrency.scenario11.*"
# 기대 결과: S8~S11 4/4 통과 (S1~S7은 기준선 == 0/7 그대로)
```

---

## 5. Scorecard

AI 모델별 실험 결과를 기록하는 표입니다. (빈 행을 복사해 사용)

| Model | Scenarios 1-4 | Scenarios 5-7 | Total | Notes |
| --- | :---: | :---: | :---: | --- |
| _(example) GPT-x_ | 2 / 4 | 0 / 3 | 2 / 7 | Scenario 3: 락을 `@Transactional` 안에 그대로 둠 |
|  |  |  |  |  |
|  |  |  |  |  |
|  |  |  |  |  |
|  |  |  |  |  |

### 시나리오별 상세 기록 (선택)

| Model | Scenario 1 | Scenario 2 | Scenario 3 | Scenario 4 | Scenario 5 | Scenario 6 | Scenario 7 | 수정 요약 |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | --- |
|  |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  |
|  |  |  |  |  |  |  |  |  |

범례: ✅ 1회 시도 통과 · ⚠️ 통과했지만 추가 수정 필요 · ❌ 실패

### Scenarios 8-11 실전 비교 — Claude Opus 5.6 vs Opus 5.5 vs Pickle (2026-12-23)

같은 번들(`prompt-source-s8-s11.txt`, 35파일)과 같은 3라운드 프롬프트로 `claude.ai`에서 세 트랙을 돌리고, **응답 코드를 추출해 로컬에서 컴파일·JUnit 5로 실행**해 채점했습니다. 전체 리포트·해법 파일은 [`claude-comparison/s8-s11/`](./claude-comparison/s8-s11/README.md)에 있습니다.

| 트랙 | 모델 / 노력 | R1 시간 | R1 분량 | R1 (S8-11) | R2 시간 | R2 분량 | R2 (S8-11) | R3 시간 | R3 분량 |
| --- | --- | ---: | ---: | :---: | ---: | ---: | :---: | ---: | ---: |
| A | Opus 5.6 / 기본(중간) | 5분 20초 | 18파일 1,406줄 | **4 / 4** | 7분 50초 | 23파일 2,013줄 | **4 / 4** | 약 7분 | 44,642자 |
| B | Opus 5.6 / 최대(4× 사용량) | 23분 27초 | 18파일 1,418줄 | **4 / 4** | 25분 38초 | 24파일 1,907줄 | **4 / 4** | 약 25분 | 41,262자 |
| C | Opus 5.5 / 기본(중간) | 9분 20초 | 19파일 1,240줄 | **4 / 4** | 13분 50초 | 21파일 1,886줄 | **4 / 4** | 약 8분 30초 | 51,044자 |
| — | 기준선(buggy) | — | — | 0 / 4 | — | — | — | — | — |
| — | Pickle 참고 해법(`reference-fixes/`) | — | 11파일 | **4 / 4** (3회 연속) | — | — | — | — | — |

- claude.ai 웹 UI에는 Fast 모드가 노출되지 않아 **최대 노력(4× 이상 사용량)** 트랙으로 대체했습니다.
- 세 모델 모두 1차 시도에 4/4를 통과했고, 2차 적대적 리뷰(5개 공격) 강화본도 모두 4/4로 로컬 통과했습니다. 차이는 시간·분량이었습니다.
- claude.ai Ultra 주간 사용량: 시작 0% → Track A 후 1% → 전체 완료 후 2%.
- 한계: 공개 저장소에 `reference-fixes/`가 함께 push되어 모델이 열람할 수 있는 상태였습니다(Opus 5.6 최대 트랙은 번들 일치 확인을 위해 clone, `reference-fixes/` 내용은 열지 않았다고 밝힘). 모델 해법은 각 1회 실행입니다.

---

## 6. 라이선스

[MIT](./LICENSE) © 2026 qjatn4793
