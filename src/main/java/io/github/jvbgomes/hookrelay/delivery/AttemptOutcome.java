package io.github.jvbgomes.hookrelay.delivery;

/** LEASE_EXPIRED: a worker claimed the delivery but never recorded a result (it probably crashed). */
public enum AttemptOutcome { SUCCESS, RETRYABLE_FAILURE, PERMANENT_FAILURE, LEASE_EXPIRED }
