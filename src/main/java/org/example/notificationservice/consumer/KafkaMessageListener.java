package org.example.notificationservice.consumer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.notificationservice.entity.EmailInboxMessage;
import org.example.notificationservice.entity.PushInboxMessage;
import org.example.notificationservice.entity.SmsInboxMessage;
import org.example.notificationservice.entity.TelegramInboxMessage;
import org.example.notificationservice.repository.EmailInboxRepository;
import org.example.notificationservice.repository.PushInboxRepository;
import org.example.notificationservice.repository.SmsInboxRepository;
import org.example.notificationservice.repository.TelegramInboxRepository;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaMessageListener {

    private final EmailInboxRepository emailInboxRepository;
    private final SmsInboxRepository smsInboxRepository;
    private final PushInboxRepository pushInboxRepository;
    private final TelegramInboxRepository telegramInboxRepository;

    @KafkaListener(topics = "email-events", groupId = "${spring.kafka.consumer.group-id}")
    public void handleEmail(String message) {
        log.info("Получено email сообщение: {}", message);

        EmailInboxMessage inboxMessage = EmailInboxMessage.builder()
                .id(UUID.randomUUID())
                .createdAt(LocalDateTime.now())
                .topic("email-events")
                .key(UUID.randomUUID().toString())
                .value(message)
                .processed(false)
                .attempt(1)
                .build();

        emailInboxRepository.save(inboxMessage);
        log.info("Email сообщение сохранено в inbox");
    }

    @KafkaListener(topics = "sms-events", groupId = "${spring.kafka.consumer.group-id}")
    public void handleSms(String message) {
        log.info("Получено sms сообщение: {}", message);

        SmsInboxMessage inboxMessage = SmsInboxMessage.builder()
                .id(UUID.randomUUID())
                .createdAt(LocalDateTime.now())
                .topic("sms-events")
                .key(UUID.randomUUID().toString())
                .value(message)
                .processed(false)
                .attempt(1)
                .build();

        smsInboxRepository.save(inboxMessage);
        log.info("SMS сообщение сохранено в inbox");
    }

    @KafkaListener(topics = "push-events", groupId = "${spring.kafka.consumer.group-id}")
    public void handlePush(String message) {
        log.info("Получено push сообщение: {}", message);

        PushInboxMessage inboxMessage = PushInboxMessage.builder()
                .id(UUID.randomUUID())
                .createdAt(LocalDateTime.now())
                .topic("push-events")
                .key(UUID.randomUUID().toString())
                .value(message)
                .processed(false)
                .attempt(1)
                .build();

        pushInboxRepository.save(inboxMessage);
        log.info("Push сообщение сохранено в inbox");
    }

    @KafkaListener(topics = "telegram-events", groupId = "${spring.kafka.consumer.group-id}")
    public void handleTelegram(String message) {
        log.info("Получено telegram сообщение: {}", message);

        TelegramInboxMessage inboxMessage = TelegramInboxMessage.builder()
                .id(UUID.randomUUID())
                .createdAt(LocalDateTime.now())
                .topic("telegram-events")
                .key(UUID.randomUUID().toString())
                .value(message)
                .processed(false)
                .attempt(1)
                .build();

        telegramInboxRepository.save(inboxMessage);
        log.info("Telegram сообщение сохранено в inbox");
    }
}