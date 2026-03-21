package com.aml.demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import io.swagger.v3.oas.annotations.OpenAPIDefinition;
import io.swagger.v3.oas.annotations.info.Contact;
import io.swagger.v3.oas.annotations.info.Info;

@SpringBootApplication
@EnableKafkaStreams
@OpenAPIDefinition(
    info = @Info(
        title = "Anti Money Laundering (AML) Detection API",
        version = "1.0.0",
        description = "Real-time AML transaction monitoring and alert system powered by Apache Kafka and Kafka Streams",
        contact = @Contact(name = "AML Team", email = "aml-team@example.com")
    )
)
public class AmlDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(AmlDemoApplication.class, args);
    }
}
