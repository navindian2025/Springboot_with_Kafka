package com.aml.demo.controller;

import com.aml.demo.model.Transaction;
import com.aml.demo.producer.TransactionProducerService;
import com.aml.demo.repository.TransactionRepository;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;


@RestController
@RequestMapping("/api/transactions")
@RequiredArgsConstructor
@Tag(name = "Transactions", description = "Submit and view financial transactions")
public class TransactionController {

    private final TransactionProducerService producerService;
    private final TransactionRepository transactionRepository;

    @PostMapping
    @Operation(summary = "Submit a single transaction",
               description = "Publishes the transaction to Kafka. The AML rules engine will analyse it and generate alerts if needed.")
    public ResponseEntity<Transaction> submitTransaction(@RequestBody Transaction transaction) {
        Transaction published = producerService.publishTransaction(transaction);
        return ResponseEntity.status(HttpStatus.CREATED).body(published);
    }

    @PostMapping("/bulk")
    @Operation(summary = "Submit multiple transactions (bulk / stress test)",
               description = "Publishes N transactions to Kafka in one request. Use count and amount parameters for quick testing.")
    public ResponseEntity<List<Transaction>> submitBulkTransactions(
            @RequestBody(required = false) List<Transaction> transactions,
            @Parameter(description = "If no body provided, generate N random transactions") @RequestParam(defaultValue = "5") int count,
            @Parameter(description = "Amount for each generated transaction") @RequestParam(defaultValue = "5000") double amount,
            @Parameter(description = "From account for generated transactions") @RequestParam(defaultValue = "ACC-DEMO") String fromAccount) {

        if (transactions == null || transactions.isEmpty()) {
            transactions = new ArrayList<>();
            String[] countries = {"US", "GB", "CA", "AU", "DE", "IR", "KP"};
            for (int i = 0; i < count; i++) {
                transactions.add(Transaction.builder()
                        .fromAccount(fromAccount)
                        .toAccount("ACC-" + (1000 + i))
                        .amount(BigDecimal.valueOf(amount + (i * 100)))
                        .currency("USD")
                        .country(countries[i % countries.length])
                        .description("Bulk test transaction #" + (i + 1))
                        .build());
            }
        }

        producerService.publishBulkTransactions(transactions);
        return ResponseEntity.status(HttpStatus.CREATED).body(transactions);
    }

    @GetMapping
    @Operation(summary = "List all received transactions")
    public ResponseEntity<List<Transaction>> getAllTransactions() {
        return ResponseEntity.ok(transactionRepository.findAll());
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get a transaction by ID")
    public ResponseEntity<Transaction> getTransactionById(@PathVariable String id) {
        return transactionRepository.findById(id)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/scenario/suspicious")
    @Operation(summary = "Run a pre-built suspicious scenario",
               description = "Submits a set of transactions covering all AML rule types: large amount, sanctions country, structuring, and high-frequency.")
    public ResponseEntity<List<Transaction>> runSuspiciousScenario() {
        List<Transaction> scenario = List.of(
            // Rule 1: Large Amount
            Transaction.builder()
                .fromAccount("JANE-DOE-001").toAccount("SHELL-CORP-99")
                .amount(new BigDecimal("50000")).currency("USD").country("US")
                .description("Large wire transfer to shell company").build(),

            // Rule 2: Sanctioned country (Iran)
            Transaction.builder()
                .fromAccount("JOHN-DOE-002").toAccount("TEHRAN-BANK-01")
                .amount(new BigDecimal("1500")).currency("USD").country("IR")
                .description("Wire to sanctioned country").build(),

            // Rule 3: Structuring
            Transaction.builder()
                .fromAccount("SMITH-003").toAccount("OFFSHORE-ACC")
                .amount(new BigDecimal("9800")).currency("USD").country("CH")
                .description("Multiple near-threshold transfers").build(),

            Transaction.builder()
                .fromAccount("SMITH-003").toAccount("OFFSHORE-ACC-2")
                .amount(new BigDecimal("9750")).currency("USD").country("CH")
                .description("Multiple near-threshold transfers").build(),

            // Rule 4: North Korea
            Transaction.builder()
                .fromAccount("ALICE-004").toAccount("PYONGYANG-01")
                .amount(new BigDecimal("200")).currency("USD").country("KP")
                .description("Sanctioned country transfer").build()
        );

        producerService.publishBulkTransactions(scenario);
        return ResponseEntity.status(HttpStatus.CREATED).body(scenario);
    }
}
