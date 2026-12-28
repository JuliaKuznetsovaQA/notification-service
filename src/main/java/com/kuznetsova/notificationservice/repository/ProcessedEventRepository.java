package com.kuznetsova.notificationservice.repository;

import com.kuznetsova.notificationservice.domain.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {
}
