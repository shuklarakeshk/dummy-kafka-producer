package com.sonata.javawa.dummies.kafka;

import jakarta.annotation.Nonnull;

public record MessageToSend(int partition, @Nonnull String message) {
}
