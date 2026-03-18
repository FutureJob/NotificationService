package org.example.notificationservice.repository;

import org.example.notificationservice.entity.TelegramInboxMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface TelegramInboxRepository extends JpaRepository<TelegramInboxMessage, UUID> {

    @Query(value = """
        SELECT * FROM telegram_inbox
        WHERE processed = false
        ORDER BY created_at ASC
        LIMIT :limit
    """, nativeQuery = true)
    List<TelegramInboxMessage> findBatch(@Param("limit") int limit);
}
