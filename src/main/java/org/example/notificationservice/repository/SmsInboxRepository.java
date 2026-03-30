package org.example.notificationservice.repository;

import org.example.notificationservice.entity.SmsInboxMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface SmsInboxRepository extends JpaRepository<SmsInboxMessage, UUID> {

    @Query(value = """
        SELECT * FROM sms_inbox
        WHERE processed = false
        ORDER BY created_at ASC
        LIMIT :limit
    """, nativeQuery = true)
    List<SmsInboxMessage> findBatch(@Param("limit") int limit);
}
