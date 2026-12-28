package com.kuznetsova.notificationservice.service;

import tools.jackson.databind.ObjectMapper;
import com.kuznetsova.notificationservice.domain.ProcessedEvent;
import com.kuznetsova.notificationservice.event.OrderCreatedEvent;
import com.kuznetsova.notificationservice.repository.ProcessedEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
public class OrderNotificationListener {

    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "order-created-events", groupId = "notification-service-group")
    @Transactional
    public void handleOrderCreated(String payload, Acknowledgment ack) throws Exception {
        OrderCreatedEvent event = objectMapper.readValue(payload, OrderCreatedEvent.class);

        // Проверка идемпотентности (Effectively-Once): если этот eventId уже в БД — пропускаем
        if (processedEventRepository.existsById(event.eventId())) {
            System.out.println("[KAFKA CONSUMER - DUPLICATE SKIPPED] Событие " + event.eventId() +
                    " для заказа #" + event.orderId() + " уже было обработано ранее!");
            ack.acknowledge();
            return;
        }

        // Имитация работы наблюдателей (Audit + Email)
        System.out.println("[KAFKA CONSUMER - AUDIT] Зафиксирован заказ #" + event.orderId() +
                ": пользователь '" + event.userName() +
                "', позиций в чеке: " + event.itemsCount() +
                ", итого: " + event.totalPrice() + " руб.");

        System.out.println("[KAFKA CONSUMER - EMAIL] Отправлен чек на " + event.userEmail() +
                " за заказ #" + event.orderId() + " на сумму " + event.totalPrice() + " руб.");

        // Сохраняем факт обработки в БД
        processedEventRepository.save(new ProcessedEvent(event.eventId(), event.orderId(), LocalDateTime.now()));

        // Подтверждаем смещение (Commit Offset) в Kafka только ПОСЛЕ успешной обработки и записи в БД
        ack.acknowledge();
    }
}
