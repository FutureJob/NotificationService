package org.example.notificationservice.repository;

import org.example.notificationservice.entity.PushInboxMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface PushInboxRepository extends JpaRepository<PushInboxMessage, UUID> {

    @Query(value = """
        SELECT * FROM push_inbox
        WHERE processed = false
        ORDER BY created_at ASC
        LIMIT :limit
    """, nativeQuery = true)
    List<PushInboxMessage> findBatch(@Param("limit") int limit);
}
