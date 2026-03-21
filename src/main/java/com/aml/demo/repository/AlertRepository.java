package com.aml.demo.repository;

import com.aml.demo.model.RiskLevel;
import com.aml.demo.model.TransactionAlert;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Repository
public class AlertRepository {

    private final Map<String, TransactionAlert> store = new ConcurrentHashMap<>();

    public TransactionAlert save(TransactionAlert alert) {
        store.put(alert.getId(), alert);
        return alert;
    }

    public List<TransactionAlert> findAll() {
        return new ArrayList<>(store.values());
    }

    public List<TransactionAlert> findByRiskLevel(RiskLevel riskLevel) {
        return store.values().stream()
                .filter(a -> a.getRiskLevel() == riskLevel)
                .collect(Collectors.toList());
    }

    public Map<RiskLevel, Long> countByRiskLevel() {
        return store.values().stream()
                .collect(Collectors.groupingBy(TransactionAlert::getRiskLevel, Collectors.counting()));
    }

    public long count() {
        return store.size();
    }
}
