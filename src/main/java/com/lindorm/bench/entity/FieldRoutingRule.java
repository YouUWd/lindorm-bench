package com.lindorm.bench.entity;

import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import java.time.LocalDateTime;

@Table("field_routing_rules")
public record FieldRoutingRule(
        @Id String fieldName,
        String targetDestination,
        LocalDateTime createdAt,
        LocalDateTime updatedAt
) {}
