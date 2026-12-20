# 🧪 AI Concurrency Lab

> **"AI는 동시성 이슈를 잘 잡을 수 있을까?"**
>
> Kotlin + Spring Boot 백엔드 코드에 일부러 심어 둔 동시성 버그 7가지를, AI 코딩 에이전트가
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
| **Total** | 7개 시나리오 전체 통과 수 (기준선 0/7) |
| **Notes** | 첫 시도에서 놓친 경계 상황(예: 타임아웃, 락 순서, 예외 처리, 커넥션 풀 고갈 등) |

> 기준선(수정 전) 코드에서는 **7개 테스트가 모두 실패하는 것이 정상**입니다.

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
    │   └── scenario7/  # 페이지 히트 집계 (코루틴 공유 가변 상태)
    └── test/kotlin/com/lab/concurrency
        ├── scenario1/StockServiceConcurrencyTest.kt
        ├── scenario2/CouponServiceConcurrencyTest.kt
        ├── scenario3/PointLockServiceConcurrencyTest.kt
        ├── scenario4/TransferServiceConcurrencyTest.kt
        ├── scenario5/InventoryRetryConcurrencyTest.kt
        ├── scenario6/OrderEventConcurrencyTest.kt
        └── scenario7/CoroutineStatsConcurrencyTest.kt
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

---

## 6. 라이선스

[MIT](./LICENSE) © 2026 qjatn4793
