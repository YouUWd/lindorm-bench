package com.lindorm.bench.service;

import com.lindorm.bench.entity.SalvageRule;
import com.lindorm.bench.repository.SalvageRuleRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

@Service
public class SalvageRuleService {

    private static final Logger log = LoggerFactory.getLogger(SalvageRuleService.class);
    private final SalvageRuleRepository repository;

    private volatile List<CompiledSalvageRule> ruleCache = new ArrayList<>();

    public SalvageRuleService(SalvageRuleRepository repository) {
        this.repository = repository;
    }

    @PostConstruct
    public void init() {
        refreshCache();
    }

    @Scheduled(fixedRate = 60000)
    public void refreshCache() {
        try {
            List<CompiledSalvageRule> newCache = new ArrayList<>();
            Iterable<SalvageRule> rules = repository.findAll();
            for (SalvageRule rule : rules) {
                if (Boolean.TRUE.equals(rule.enabled())) {
                    // Pre-compile regex patterns during cache refresh, not during hot-path processing
                    Pattern compiledPattern = null;
                    if (Boolean.TRUE.equals(rule.isRegex())) {
                        try {
                            compiledPattern = Pattern.compile(rule.searchPattern());
                        } catch (Exception e) {
                            log.error("Invalid regex in salvage rule '{}': {}", rule.ruleName(), rule.searchPattern(), e);
                            continue; // Skip invalid rules
                        }
                    }
                    newCache.add(new CompiledSalvageRule(rule, compiledPattern));
                }
            }
            this.ruleCache = newCache;
            log.debug("Refreshed Salvage Rules from MySQL: {} rules loaded.", newCache.size());
        } catch (Exception e) {
            log.error("Failed to refresh salvage rules from MySQL", e);
        }
    }

    public String applyRules(String jsonPayload) {
        String processed = jsonPayload;
        for (CompiledSalvageRule compiled : ruleCache) {
            if (processed.contains(compiled.rule().targetKeyword())) {
                try {
                    if (compiled.compiledPattern() != null) {
                        // Use pre-compiled Pattern instead of String.replaceAll()
                        processed = compiled.compiledPattern()
                                .matcher(processed)
                                .replaceAll(compiled.rule().replacePattern());
                    } else {
                        processed = processed.replace(
                                compiled.rule().searchPattern(), 
                                compiled.rule().replacePattern());
                    }
                } catch (Exception e) {
                    log.error("Failed to apply salvage rule '{}' to payload", compiled.rule().ruleName(), e);
                }
            }
        }
        return processed;
    }

    /**
     * Wrapper that pairs a SalvageRule with its pre-compiled Pattern (null for literal rules).
     */
    private record CompiledSalvageRule(SalvageRule rule, Pattern compiledPattern) {}
}
