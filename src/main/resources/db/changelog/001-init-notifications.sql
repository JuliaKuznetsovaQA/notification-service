--liquibase formatted sql

--changeset kuznetsova:1
CREATE TABLE processed_events (
                                  event_id VARCHAR(64) PRIMARY KEY,
                                  order_id BIGINT NOT NULL,
                                  processed_at TIMESTAMP NOT NULL
);
