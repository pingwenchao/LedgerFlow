package com.pingwenchao.ledgerflow.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pingwenchao.ledgerflow.config.LedgerMetrics;
import com.pingwenchao.ledgerflow.domain.Account;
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
import java.util.Comparator;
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
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class BatchLedgerConsumer {

    private static final Logger log = LoggerFactory.getLogger(BatchLedgerConsumer.class);

    private final AccountRepository accountRepository;
    private final LedgerTransactionRepository txRepository;
    private final LedgerEntryRepository entryRepository;
    private final LedgerMetrics metrics;
    private final ObjectMapper objectMapper;
    private final Map<String, Long> revenueShardIdCache = new ConcurrentHashMap<>();

    public BatchLedgerConsumer(
            AccountRepository accountRepository,
            LedgerTransactionRepository txRepository,
            LedgerEntryRepository entryRepository,
            LedgerMetrics metrics,
            ObjectMapper objectMapper) {
        this.accountRepository = accountRepository;
        this.txRepository = txRepository;
        this.entryRepository = entryRepository;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
    }

    private Long resolveRevenueShardId(Long userAccountId) {
        String shardAccountNo = LedgerCoreService.revenueAccountNoFor(userAccountId);
        return revenueShardIdCache.computeIfAbsent(shardAccountNo, no ->
                accountRepository.findIdByAccountNo(no)
                        .orElseThrow(() -> new IllegalStateException("Missing revenue shard account: " + no)));
    }

    @KafkaListener(
            topics = "${ledgerflow.kafka.micro-charge-topic:ledger.micro.charges}",
            containerFactory = "batchKafkaListenerContainerFactory")
    @Transactional
    public void consumeBatch(List<MicroChargeEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }

        for (MicroChargeEvent ev : events) {
            if (ev.simulatePoison() || ev.amount() <= 0) {
                throw new IllegalArgumentException("Poison micro-charge event rejected: " + ev.txNo());
            }
        }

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

        List<MicroChargeEvent> orderedEvents = new ArrayList<>(events);
        orderedEvents.sort(Comparator.comparing(MicroChargeEvent::accountId)
                .thenComparing(e -> e.occurredAt() != null ? e.occurredAt().toEpochMilli() : 0L));

        Set<String> seenInBatch = new HashSet<>();
        List<LedgerEntry> entriesToSave = new ArrayList<>(orderedEvents.size() * 2);

        for (MicroChargeEvent ev : orderedEvents) {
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
            if (user == null || revenue == null) {
                throw new IllegalStateException("Target or revenue shard account missing for micro-charge: " + ev.accountId());
            }
            if (user.getAvailableBalance() < ev.amount()) {
                throw new IllegalStateException(
                        "DB balance underflow for account " + user.getId() + " on tx " + ev.txNo());
            }

            user.setAvailableBalance(user.getAvailableBalance() - ev.amount());
            revenue.setAvailableBalance(revenue.getAvailableBalance() + ev.amount());

            LedgerTransaction tx = new LedgerTransaction(
                    ev.txNo(),
                    user.getId(),
                    ev.idempotencyKey(),
                    TxType.MICRO_CHARGE,
                    ev.amount(),
                    ev.referenceId());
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
            metrics.recordTx(TxType.MICRO_CHARGE.name());
        }

        if (!entriesToSave.isEmpty()) {
            accountRepository.saveAll(accountMap.values());
            entryRepository.saveAll(entriesToSave);
            accountRepository.flush();
            entryRepository.flush();
        }
    }

    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            return null;
        }
    }
}
