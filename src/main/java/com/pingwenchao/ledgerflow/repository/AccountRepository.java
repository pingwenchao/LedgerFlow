package com.pingwenchao.ledgerflow.repository;

import com.pingwenchao.ledgerflow.domain.Account;
import com.pingwenchao.ledgerflow.domain.AccountType;
import jakarta.persistence.LockModeType;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface AccountRepository extends JpaRepository<Account, Long> {

    Optional<Account> findByAccountNo(String accountNo);

    List<Account> findByAccountTypeOrderByIdAsc(AccountType accountType);

    @Query("SELECT a.id FROM Account a WHERE a.accountNo = :accountNo")
    Optional<Long> findIdByAccountNo(@Param("accountNo") String accountNo);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT a FROM Account a WHERE a.id IN :ids ORDER BY a.id ASC")
    List<Account> findAllByIdsForUpdateOrdered(@Param("ids") Collection<Long> ids);

    @Modifying(clearAutomatically = false, flushAutomatically = true)
    @Query("UPDATE Account a SET a.availableBalance = a.availableBalance + :delta, a.version = a.version + 1 WHERE a.id = :id")
    int addAvailableBalanceAtomic(@Param("id") Long id, @Param("delta") long delta);
}
