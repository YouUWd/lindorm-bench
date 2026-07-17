package com.lindorm.bench.spi;

public interface MqttMessageConsumer {
    /**
     * Start consuming messages.
     */
    void start();

    /**
     * Stop consuming messages.
     */
    void stop();
}
