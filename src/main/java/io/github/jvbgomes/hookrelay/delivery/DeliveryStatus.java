package io.github.jvbgomes.hookrelay.delivery;

/** PENDING → IN_PROGRESS → SUCCEEDED | PENDING (retry) | DEAD. DEAD → PENDING only by manual retry. */
public enum DeliveryStatus { PENDING, IN_PROGRESS, SUCCEEDED, DEAD }
