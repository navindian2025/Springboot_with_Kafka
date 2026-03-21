package com.aml.demo.controller;

import com.aml.demo.model.RiskLevel;
import com.aml.demo.repository.AlertRepository;
import com.aml.demo.repository.TransactionRepository;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/dashboard")
@RequiredArgsConstructor
@Tag(name = "Dashboard", description = "AML monitoring dashboard statistics")
public class DashboardController {

    private final TransactionRepository transactionRepository;
    private final AlertRepository alertRepository;

    @GetMapping
    @Operation(summary = "Get overall AML monitoring statistics")
    public ResponseEntity<Map<String, Object>> getDashboard() {
        Map<RiskLevel, Long> alertsByRisk = alertRepository.countByRiskLevel();

        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("generatedAt", LocalDateTime.now().toString());
        stats.put("totalTransactions", transactionRepository.count());
        stats.put("totalAlerts", alertRepository.count());
        stats.put("criticalAlerts", alertsByRisk.getOrDefault(RiskLevel.CRITICAL, 0L));
        stats.put("highAlerts", alertsByRisk.getOrDefault(RiskLevel.HIGH, 0L));
        stats.put("mediumAlerts", alertsByRisk.getOrDefault(RiskLevel.MEDIUM, 0L));
        stats.put("lowAlerts", alertsByRisk.getOrDefault(RiskLevel.LOW, 0L));
        stats.put("alertsByRiskLevel", alertsByRisk);
        stats.put("status", alertRepository.count() > 0 ? "Alerts detected - compliance review required" : "No alerts - system clean");

        return ResponseEntity.ok(stats);
    }
}
