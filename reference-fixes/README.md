# Reference fixes — S8~S11

기준선(`src/`)은 일부러 버그를 남긴 상태입니다. 이 폴더의 파일들은 각 시나리오의 참고 해법으로,
`src/`와 같은 디렉터리 구조(`src/main/kotlin/...`)를 그대로 미러링합니다.

## 적용 방법

```bash
# 저장소 루트에서
for d in reference-fixes/scenario*/src; do cp -r "$d"/. src/; done

./gradlew test --tests "com.lab.concurrency.scenario8.*" \
               --tests "com.lab.concurrency.scenario9.*" \
               --tests "com.lab.concurrency.scenario10.*" \
               --tests "com.lab.concurrency.scenario11.*"
# → 4 tests successful (S1~S7은 기준선과 동일하게 실패 그대로)
```

## 시나리오별 해법 요약

| 시나리오 | 바꾼 파일 | 핵심 수정 |
| --- | --- | --- |
| **S8** 분산 락 TTL + 펜싱 토큰 | `FencedDocument.kt`, `FencedDocumentRepository.kt`, `FencedDocumentService.kt` | 문서 엔티티에 `fencingToken` 컬럼 추가, 저장소 경계에서 조건부 UPDATE(`where fencing_token < :token`)로 최신 토큰만 허용, 실패 시 `StaleFencingTokenException`. 느린 작업을 `@Transactional` 밖으로 빼 긴 트랜잭션 제거 |
| **S9** 아웃박스 + 소비자 | `OutboxEventRepository.kt`, `OutboxRelay.kt`, `OrderProjectionConsumer.kt`, `OrderSideEffectRepository.kt`, `OrderSideEffect.kt` | 원자적 조건부 UPDATE(`PENDING → PROCESSING` + lease)로 행 선점 후 발행. 소비자는 `eventId` 멱등성 + `sequence <= lastSequence` 무시 + `CANCELLED` 종료 상태 보호, `event_id` 유니크 제약 |
| **S10** 사가 보상 + Idempotency | `SagaEntities.kt`, `SagaRepositories.kt`, `StockReservationService.kt`, `PaymentService.kt`, `PointsService.kt`, `CheckoutSagaService.kt` | PK 제약을 이용한 INSERT-only 선점(동시 요청은 대기 후 같은 결과 반환), 단계별 멱등화, 재고 원자적 조건부 차감, 실패 시 역순 보상(포인트 회수 → 결제 환불 → 재고 복구) 모두 멱등, (idempotency_key, type) 유니크 제약 |
| **S11** 정산 배치 | `SettlementEntryRepository.kt`, `SettlementChunkProcessor.kt`, `SettlementBatchService.kt` | 오프셋 페이징 → 키셋 커서(`status = :status and id > :lastId order by id`)로 교체하고 커서를 먼저 전진, 항목별 `REQUIRES_NEW` 트랜잭션 + 실패 시 별도 트랜잭션으로 `FAILED` 기록(독약 격리), 계좌는 항상 id 오름차순으로 락 획득(역순 데드락 제거) |
