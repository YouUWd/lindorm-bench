package com.lindorm.bench.repository;

import com.lindorm.bench.entity.FieldRoutingRule;
import org.springframework.data.repository.CrudRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface FieldRoutingRuleRepository extends CrudRepository<FieldRoutingRule, String> {
}
