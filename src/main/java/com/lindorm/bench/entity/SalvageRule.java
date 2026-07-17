package com.lindorm.bench.entity;

import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import java.time.LocalDateTime;

@Table("salvage_rules")
public record SalvageRule(
        @Id Integer id,
        String ruleName,
        String targetKeyword,
        String searchPattern,
        String replacePattern,
        Boolean isRegex,
        Boolean enabled,
        LocalDateTime createdAt,
        LocalDateTime updatedAt
) {}
