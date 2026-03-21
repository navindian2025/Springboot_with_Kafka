package com.aml.demo.producer;

import com.aml.demo.model.Transaction;
import com.aml.demo.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.util.concurrent.ListenableFuture;
import org.springframework.util.concurrent.ListenableFutureCallback;

import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class TransactionProducerService {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final TransactionRepository transactionRepository;

    @Value("${aml.kafka.topics.transactions}")
    private String transactionsTopic;

    /**
     * Publishes a transaction to the Kafka transactions topic.
     * Key = fromAccount ensures all transactions from the same account
     * land on the same partition (ordering guarantee).
     */
    public Transaction publishTransaction(Transaction transaction) {
        transactionRepository.save(transaction);

        ListenableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(transactionsTopic, transaction.getFromAccount(), transaction);

        future.addCallback(new ListenableFutureCallback<SendResult<String, Object>>() {
            @Override
            public void onSuccess(SendResult<String, Object> result) {
                log.info("Transaction published | ID: {} | Account: {} | Amount: {} {} | Partition: {} | Offset: {}",
                        transaction.getId(),
                        transaction.getFromAccount(),
                        transaction.getAmount(),
                        transaction.getCurrency(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }

            @Override
            public void onFailure(Throwable ex) {
                log.error("Failed to publish transaction ID: {} | Error: {}", transaction.getId(), ex.getMessage());
            }
        });

        return transaction;
    }

    /**
     * Publish multiple transactions (bulk / stress test).
     */
    public void publishBulkTransactions(List<Transaction> transactions) {
        log.info("Publishing {} transactions in bulk...", transactions.size());
        transactions.forEach(this::publishTransaction);
    }
}
