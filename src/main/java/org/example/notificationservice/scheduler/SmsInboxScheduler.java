package org.example.notificationservice.scheduler;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.notificationservice.entity.SmsInboxMessage;
import org.example.notificationservice.repository.SmsInboxRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class SmsInboxScheduler {

    private final SmsInboxRepository repository;

    @Value("${inbox.batch-size}")
    private int batchSize;

    @Scheduled(fixedDelayString = "${inbox.delay-ms}")
    public void process() {
        List<SmsInboxMessage> batch = repository.findBatch(batchSize);

        for (SmsInboxMessage msg : batch) {
            try {
                log.info("Обработка SMS: key={}, value={}", msg.getKey(), msg.getValue());
                msg.setProcessed(true);

            } catch (Exception e) {
                msg.setAttempt(msg.getAttempt() + 1);
                log.error("Ошибка обработки SMS {}: {}", msg.getId(), e.getMessage());
            }
        }
        repository.saveAll(batch);
    }
}
