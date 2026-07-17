package com.lindorm.bench.spi;

import java.util.Map;

public interface StateDeduplicationCache {
    /**
     * Update device states in the cache and return ONLY the states that have actually changed.
     * 
     * @param deviceId The device ID
     * @param newStates The newly reported states from MQTT
     * @return A map containing only the key-value pairs that are different from the cached values, or null/empty if nothing changed.
     */
    Map<String, Object> filterChangedStates(String deviceId, Map<String, Object> newStates);
}
