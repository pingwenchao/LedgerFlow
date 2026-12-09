package com.pingwenchao.ledgerflow.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pingwenchao.ledgerflow.config.LedgerMetrics;
import com.pingwenchao.ledgerflow.domain.Account;
import com.pingwenchao.ledgerflow.domain.AccountType;
import com.pingwenchao.ledgerflow.domain.BucketType;
import com.pingwenchao.ledgerflow.domain.EntryDirection;
import com.pingwenchao.ledgerflow.domain.LedgerEntry;
import com.pingwenchao.ledgerflow.domain.LedgerTransaction;
import com.pingwenchao.ledgerflow.domain.TxType;
import com.pingwenchao.ledgerflow.dto.ApiDtos.TransactionResponse;
import com.pingwenchao.ledgerflow.dto.MicroChargeEvent;
import com.pingwenchao.ledgerflow.repository.AccountRepository;
import com.pingwenchao.ledgerflow.repository.LedgerEntryRepository;
import com.pingwenchao.ledgerflow.repository.LedgerTransactionRepository;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class BatchLedgerConsumer {

    public static final String LISTENER_ID = "microChargeBatchListener";

    private static final Logger log = LoggerFactory.getLogger(BatchLedgerConsumer.class);

    private final AccountRepository accountRepository;
    private final LedgerTransactionRepository txRepository;
    private final LedgerEntryRepository entryRepository;
    private final LedgerMetrics metrics;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate requiresNewTx;
    private final Map<String, Long> revenueShardIdCache = new ConcurrentHashMap<>();

    public BatchLedgerConsumer(
            AccountRepository accountRepository,
            LedgerTransactionRepository txRepository,
            LedgerEntryRepository entryRepository,
            LedgerMetrics metrics,
            ObjectMapper objectMapper,
            PlatformTransactionManager txManager) {
        this.accountRepository = accountRepository;
        this.txRepository = txRepository;
        this.entryRepository = entryRepository;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
        this.requiresNewTx = new TransactionTemplate(txManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    private Long resolveRevenueShardId(Long userAccountId) {
        String shardAccountNo = LedgerCoreService.revenueAccountNoFor(userAccountId);
        return revenueShardIdCache.computeIfAbsent(shardAccountNo, no ->
                accountRepository.findIdByAccountNo(no)
                        .orElseThrow(() -> new IllegalStateException("Missing revenue shard account: " + no)));
    }

    private static boolean isStructurallyInvalid(MicroChargeEvent ev) {
        return ev == null
                || ev.accountId() == null
                || ev.txNo() == null || ev.txNo().isBlank()
                || ev.idempotencyKey() == null || ev.idempotencyKey().isBlank()
                || ev.amount() <= 0L;
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = "${ledgerflow.kafka.micro-charge-topic:ledger.micro.charges}",
            containerFactory = "batchKafkaListenerContainerFactory")
    public void consumeBatch(List<MicroChargeEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }

        // Locate the first structurally invalid / poison record in Kafka offset order.
        // If a valid prefix precedes it, commit the prefix in its own DB transaction FIRST,
        // then throw BatchListenerFailedException(msg, poisonIdx) so Spring Kafka commits
        // offsets [0..poisonIdx-1], retries and DLQs ONLY the single poison record, and
        // re-delivers [poisonIdx+1..N-1] cleanly without dropping healthy sibling events!
        int poisonIdx = -1;
        for (int i = 0; i < events.size(); i++) {
            if (isStructurallyInvalid(events.get(i))) {
                poisonIdx = i;
                break;
            }
        }

        if (poisonIdx == 0) {
            MicroChargeEvent bad = events.get(0);
            throw new BatchListenerFailedException(
                    "Poison micro-charge event rejected: " + (bad != null ? bad.txNo() : "null"), 0);
        }

        List<MicroChargeEvent> validSlice = poisonIdx > 0 ? events.subList(0, poisonIdx) : events;
        try {
            Integer persisted = requiresNewTx.execute(status -> persistValidBatch(validSlice));
            recordCommittedMetrics(persisted != null ? persisted : 0);
        } catch (BadRecordAtIndexException badRec) {
            int failedIdx = badRec.getBatchIndex();
            if (failedIdx > 0) {
                Integer prefixPersisted = requiresNewTx.execute(
                        status -> persistValidBatch(validSlice.subList(0, failedIdx)));
                recordCommittedMetrics(prefixPersisted != null ? prefixPersisted : 0);
            }
            throw new BatchListenerFailedException(badRec.getMessage(), failedIdx);
        }

        if (poisonIdx > 0) {
            MicroChargeEvent bad = events.get(poisonIdx);
            throw new BatchListenerFailedException(
                    "Poison micro-charge event rejected: " + (bad != null ? bad.txNo() : "null"), poisonIdx);
        }
    }

    private void recordCommittedMetrics(int count) {
        for (int i = 0; i < count; i++) {
            metrics.recordTx(TxType.MICRO_CHARGE.name());
        }
    }

    private int persistValidBatch(List<MicroChargeEvent> events) {
        // Collect all user account IDs + their corresponding sharded revenue account IDs as scalar IDs
        // (never loading unlocked entities into Hibernate L1 cache!) and lock strictly in account_id ASC order!
        Set<Long> lockIds = new TreeSet<>();
        Map<Long, Long> userToRevenueShardId = new HashMap<>();
        for (MicroChargeEvent ev : events) {
            Long revId = resolveRevenueShardId(ev.accountId());
            userToRevenueShardId.put(ev.accountId(), revId);
            lockIds.add(ev.accountId());
            lockIds.add(revId);
        }

        List<Account> lockedAccounts = accountRepository.findAllByIdsForUpdateOrdered(lockIds);
        Map<Long, Account> accountMap = new HashMap<>();
        for (Account acc : lockedAccounts) {
            accountMap.put(acc.getId(), acc);
        }

        // All required account rows are now pessimistically locked in strict id ASC order.
        // Process events in exact Kafka offset order so any missing-account / DB-underflow
        // failure pinpoints the exact lowest offset index for prefix-commit + single-record DLQ isolation.
        Set<String> seenInBatch = new HashSet<>();
        List<LedgerEntry> entriesToSave = new ArrayList<>(events.size() * 2);
        int persistedCount = 0;

        for (int i = 0; i < events.size(); i++) {
            MicroChargeEvent ev = events.get(i);
            String dedupKey = ev.accountId() + ":" + ev.idempotencyKey();
            if (!seenInBatch.add(dedupKey)) {
                continue;
            }
            if (txRepository.findByAccountIdAndIdempotencyKey(ev.accountId(), ev.idempotencyKey()).isPresent()) {
                log.debug("Skipping duplicate Kafka micro-charge delivery for ({}, {})",
                        ev.accountId(), ev.idempotencyKey());
                continue;
            }

            Account user = accountMap.get(ev.accountId());
            Account revenue = accountMap.get(userToRevenueShardId.get(ev.accountId()));
            if (user == null || revenue == null || user.getAccountType() != AccountType.USER_WALLET) {
                throw new BadRecordAtIndexException(
                        i, "Target wallet or revenue shard account invalid/missing for micro-charge: " + ev.accountId());
            }
            if (user.getAvailableBalance() < ev.amount()) {
                throw new BadRecordAtIndexException(
                        i, "DB balance underflow for account " + user.getId() + " on tx " + ev.txNo());
            }

            user.setAvailableBalance(Math.subtractExact(user.getAvailableBalance(), ev.amount()));
            revenue.setAvailableBalance(Math.addExact(revenue.getAvailableBalance(), ev.amount()));

            LedgerTransaction tx = new LedgerTransaction(
                    ev.txNo(),
                    user.getId(),
                    ev.idempotencyKey(),
                    TxType.MICRO_CHARGE,
                    ev.amount(),
                    ev.referenceId());
            tx.setRequestHash(LedgerCoreService.computeRequestHash(
                    "MICRO_CHARGE", ev.accountId(), ev.amount(), ev.referenceId()));
            TransactionResponse snap = new TransactionResponse(
                    ev.txNo(),
                    user.getId(),
                    ev.idempotencyKey(),
                    TxType.MICRO_CHARGE.name(),
                    ev.amount(),
                    user.getAvailableBalance(),
                    user.getFrozenBalance(),
                    "POSTED",
                    ev.referenceId(),
                    false,
                    ev.occurredAt());
            tx.setResponseSnapshot(toJson(snap));
            tx = txRepository.save(tx);

            entriesToSave.add(new LedgerEntry(
                    tx.getId(), user.getId(), BucketType.AVAILABLE,
                    EntryDirection.DEBIT, ev.amount(), user.getAvailableBalance()));
            entriesToSave.add(new LedgerEntry(
                    tx.getId(), revenue.getId(), BucketType.AVAILABLE,
                    EntryDirection.CREDIT, ev.amount(), revenue.getAvailableBalance()));
            persistedCount++;
        }

        if (!entriesToSave.isEmpty()) {
            accountRepository.saveAll(accountMap.values());
            entryRepository.saveAll(entriesToSave);
            accountRepository.flush();
            entryRepository.flush();
        }
        return persistedCount;
    }

    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            return null;
        }
    }

    private static final class BadRecordAtIndexException extends RuntimeException {
        private final int batchIndex;

        BadRecordAtIndexException(int batchIndex, String message) {
            super(message);
            this.batchIndex = batchIndex;
        }

        int getBatchIndex() {
            return batchIndex;
        }
    }
}
