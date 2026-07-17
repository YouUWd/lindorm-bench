package com.lindorm.bench.repository;

import com.lindorm.bench.entity.SalvageRule;
import org.springframework.data.repository.CrudRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface SalvageRuleRepository extends CrudRepository<SalvageRule, Integer> {
}
