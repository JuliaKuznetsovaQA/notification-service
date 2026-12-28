package com.kuznetsova.notificationservice.event;

import java.math.BigDecimal;

public record OrderCreatedEvent(
        String eventId,
        Long orderId,
        String userName,
        String userEmail,
        int itemsCount,
        BigDecimal totalPrice) {}
