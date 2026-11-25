CREATE TABLE notifications (
                               event_id        UUID          PRIMARY KEY,           -- eventId do evento de origem: é a inbox
                               order_id        UUID          NOT NULL,
                               customer_id     UUID          NOT NULL,
                               type            VARCHAR(30)   NOT NULL,              -- ORDER_CONFIRMED | ORDER_CANCELLED
                               to_email        VARCHAR(200),                        -- nulo se o cliente não tem e-mail
                               subject         VARCHAR(200)  NOT NULL,
                               body            TEXT          NOT NULL,
                               status          VARCHAR(20)   NOT NULL,              -- PENDING | SENT | FAILED
                               attempts        INT           NOT NULL DEFAULT 0,
                               last_error      TEXT,
                               next_attempt_at TIMESTAMPTZ   NOT NULL DEFAULT now(),
                               created_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
                               sent_at         TIMESTAMPTZ
);

-- Só as pendentes: mantém a busca do envio rápida.
CREATE INDEX idx_notifications_due ON notifications (next_attempt_at) WHERE status = 'PENDING';