package com.lindorm.bench.spi;

import java.util.Map;

public interface StateChangeLogger {
    /**
     * Log the state changes to a persistent storage (e.g. MySQL).
     * 
     * @param deviceId The device ID
     * @param timestamp The timestamp of the event
     * @param changedStates The states that have changed
     */
    void logStateChanges(String deviceId, long timestamp, Map<String, Object> changedStates);
}
