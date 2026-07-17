package com.lindorm.bench.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.lindorm.bench.spi.StateDeduplicationCache;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

@Component
public class CaffeineStateCache implements StateDeduplicationCache {

    // Cache to store the latest state for each device.
    // The key is deviceId, the value is a map of states.
    private final Cache<String, Map<String, Object>> deviceStatesCache;

    public CaffeineStateCache() {
        this.deviceStatesCache = Caffeine.newBuilder()
                .maximumSize(10_000)
                .expireAfterAccess(24, TimeUnit.HOURS)
                .build();
    }

    @Override
    public Map<String, Object> filterChangedStates(String deviceId, Map<String, Object> newStates) {
        if (newStates == null || newStates.isEmpty()) {
            return null;
        }

        Map<String, Object> changedStates = new HashMap<>();
        
        deviceStatesCache.asMap().compute(deviceId, (key, existingStates) -> {
            if (existingStates == null) {
                // If it's a new device, all states are considered "changed"
                changedStates.putAll(newStates);
                return new ConcurrentHashMap<>(newStates);
            }

            // Compare and find changed states
            for (Map.Entry<String, Object> entry : newStates.entrySet()) {
                String stateKey = entry.getKey();
                Object newValue = entry.getValue();
                Object existingValue = existingStates.get(stateKey);

                if (!java.util.Objects.equals(newValue, existingValue)) {
                    changedStates.put(stateKey, newValue);
                    existingStates.put(stateKey, newValue); // Update the cache inline
                }
            }

            return existingStates;
        });

        return changedStates.isEmpty() ? null : changedStates;
    }
}
