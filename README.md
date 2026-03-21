# AML Spring Boot and Kafka Demo

A complete, production-style Anti Money Laundering (AML) demonstration built on Spring Boot 3 + Apache Kafka (Producer, Consumer, and Kafka Streams). The project detects suspicious financial transactions in real time.

---

## 1. System Architecture

POST /api/transactions
       |
       v
TransactionProducerService ---> [transactions] Kafka topic
       |
       +---> TransactionConsumerService (AML Rules Engine)
       |          +-- Rule 1: Amount >= $10,000  -> LARGE_AMOUNT alert
       |          +-- Rule 2: Country in blacklist -> SUSPICIOUS_COUNTRY alert
       |          +-- Rule 3: Amount $9,500 - $9,999 -> STRUCTURING alert
       |          +-- Rule 4: Freq counter -> HIGH_FREQUENCY alert
       |                  +---> [alerts] topic
       |                            +---> AlertConsumerService (stores + logs)
       |
       +---> AmlStreamProcessor (Kafka Streams)
                  +-- Branch 1: Amount filter -> [high-risk-transactions]
                  +-- Branch 2: Country filter -> [high-risk-transactions]
                  +-- Branch 3: 1-min tumbling window count -> [frequency-alerts]

---

## 2. AML Rules Detected

| Rule | Trigger | Risk Level |
|------|---------|------------|
| Large Amount | Transaction >= $10,000 | HIGH |
| Sanctioned Country | Country code is IR, KP, SY, CU, SD | CRITICAL |
| Structuring | Amount is between $9,500 and $9,999 | HIGH |
| High Frequency (Standard) | Over 10 lifetime transactions per account | MEDIUM |
| Kafka Streams Window | 5 or more transactions within 1 rolling minute | HIGH |

---

## 3. How to Run Locally

### Prerequisites
- Java 11 or higher
- Maven 3.6+
- Apache Kafka 3.7.0 (or Docker Desktop)

### Step 1: Start Kafka
Navigate to your Kafka installation directory.
Terminal 1 (Zookeeper):
```powershell
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

Terminal 2 (Kafka Broker):
```powershell
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

### Step 2: Build and Run the Application
Open a new terminal in the project root directory.

```powershell
mvn clean package -DskipTests
mvn spring-boot:run
```
The application will start on http://localhost:8080.

---

## 4. Testing the Application

### Using Swagger UI
Navigate to `http://localhost:8080/swagger-ui.html` in your web browser for an interactive API console.

### Using cURL (Command Line)

1. Submit a suspicious transaction scenario (triggers multiple rules instantly):
```bash
curl -X POST http://localhost:8080/api/transactions/scenario/suspicious
```

2. Check the generated AML alerts summary:
```bash
curl http://localhost:8080/api/alerts/summary
```

3. Check the Compliance Dashboard statistics:
```bash
curl http://localhost:8080/api/dashboard
```

---

## 5. View Messages in Kafka Queues (CLI)

To prove messages are successfully flowing through Kafka, open a new terminal in your Kafka installation directory:

View Incoming Transactions:
```powershell
.\bin\windows\kafka-console-consumer.bat --topic transactions --from-beginning --bootstrap-server localhost:9092
```

View Processed Alerts:
```powershell
.\bin\windows\kafka-console-consumer.bat --topic alerts --from-beginning --bootstrap-server localhost:9092
```

---

## 6. Docker & Cloud Deployment

If you have Docker Desktop installed, you can start all necessary backend services in one command:
```powershell
docker-compose up -d
```
This starts:
- Zookeeper
- Kafka Broker
- Kafka UI (available on Port 8081)
- The AML Spring Boot Application

For cloud deployment (AWS MSK, Confluent Cloud), update the `application-cloud.yml` file and start the application using the `cloud` Spring profile:
```powershell
java -jar -Dspring.profiles.active=cloud target/aml-kafka-demo-1.0.0.jar
```




http://localhost:8080/swagger-ui/index.html#/Transactions/getAllTransactions



<img width="1584" height="913" alt="image" src="https://github.com/user-attachments/assets/2417b44c-f8f7-4538-892d-ce137de2a3f4" />




http://localhost:9000/topic/alerts

<img width="1739" height="986" alt="image" src="https://github.com/user-attachments/assets/e0597a84-34f5-4a96-b7c4-2b0dbc12f7d3" />
