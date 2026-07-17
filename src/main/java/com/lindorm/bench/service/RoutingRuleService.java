package com.lindorm.bench.service;

import com.lindorm.bench.entity.FieldRoutingRule;
import com.lindorm.bench.repository.FieldRoutingRuleRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

@Service
public class RoutingRuleService {

    private static final Logger log = LoggerFactory.getLogger(RoutingRuleService.class);
    private final FieldRoutingRuleRepository repository;

    private volatile Map<String, String> ruleCache = Collections.emptyMap();

    public RoutingRuleService(FieldRoutingRuleRepository repository) {
        this.repository = repository;
    }

    @PostConstruct
    public void init() {
        refreshCache();
    }

    @Scheduled(fixedRate = 60000)
    public void refreshCache() {
        try {
            Map<String, String> newCache = new HashMap<>();
            Iterable<FieldRoutingRule> rules = repository.findAll();
            for (FieldRoutingRule rule : rules) {
                newCache.put(rule.fieldName(), rule.targetDestination());
            }
            this.ruleCache = Collections.unmodifiableMap(newCache);
            log.debug("Refreshed Field Routing Rules from MySQL: {} rules loaded.", newCache.size());
        } catch (Exception e) {
            log.error("Failed to refresh field routing rules from MySQL", e);
        }
    }

    public String getTargetDestination(String fieldName) {
        return ruleCache.get(fieldName);
    }
}
