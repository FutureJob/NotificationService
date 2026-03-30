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
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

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
    @Transactional
    public void handleEmail(
            String message,
            @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        log.info("Получено email сообщение  key: {}", key);

        EmailInboxMessage inboxMessage = EmailInboxMessage.builder()
                .id(UUID.randomUUID())
                .createdAt(LocalDateTime.now())
                .topic("email-events")
                .key(key)
                .value(message)
                .processed(false)
                .attempt(1)
                .build();

        emailInboxRepository.save(inboxMessage);
        log.info("Email сообщение сохранено в inbox");
    }


    @KafkaListener(topics = "sms-events", groupId = "${spring.kafka.consumer.group-id}")
    @Transactional
    public void handleSms(
            String message,
            @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        log.info("Получено sms сообщение  key: {}", key);

        SmsInboxMessage inboxMessage = SmsInboxMessage.builder()
                .id(UUID.randomUUID())
                .createdAt(LocalDateTime.now())
                .topic("sms-events")
                .key(key)
                .value(message)
                .processed(false)
                .attempt(1)
                .build();

        smsInboxRepository.save(inboxMessage);
        log.info("SMS сообщение сохранено в inbox");
    }


    @KafkaListener(topics = "push-events", groupId = "${spring.kafka.consumer.group-id}")
    @Transactional
    public void handlePush(
            String message,
            @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        log.info("Получено push сообщение key: {}", key);

        PushInboxMessage inboxMessage = PushInboxMessage.builder()
                .id(UUID.randomUUID())
                .createdAt(LocalDateTime.now())
                .topic("push-events")
                .key(key)
                .value(message)
                .processed(false)
                .attempt(1)
                .build();

        pushInboxRepository.save(inboxMessage);
        log.info("Push сообщение сохранено в inbox");
    }


    @KafkaListener(topics = "telegram-events", groupId = "${spring.kafka.consumer.group-id}")
    @Transactional
    public void handleTelegram(
            String message,
            @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        log.info("Получено telegram сообщение key: {}", key);

        TelegramInboxMessage inboxMessage = TelegramInboxMessage.builder()
                .id(UUID.randomUUID())
                .createdAt(LocalDateTime.now())
                .topic("telegram-events")
                .key(key)
                .value(message)
                .processed(false)
                .attempt(1)
                .build();

        telegramInboxRepository.save(inboxMessage);
        log.info("Telegram сообщение сохранено в inbox");
    }
}