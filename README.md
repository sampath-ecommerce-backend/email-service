# Email Service

## A) Abstract

The Email Service is an asynchronous notification microservice in the e-commerce platform. It solves the problem of sending transactional emails (e.g., welcome emails on signup) without blocking the primary business flow. Instead of the User Service waiting for an SMTP call to complete before returning a signup response, it publishes an event to an Apache Kafka topic (`signup-email`) and returns immediately. The Email Service runs independently, consumes that event, and sends the email via SMTP (Gmail) — completely decoupled from the User Service.

Built on Spring Boot 4.0.2 with Spring Kafka and JavaMail (javax.mail), it listens on the `sendEmailEvent` Kafka topic (group: `emailServiceGroup`) and sends HTML-formatted emails via Gmail's SMTP server on port 465 (SSL).

**Tech Stack:** Java 25, Spring Boot 4.0.2, Apache Kafka (spring-kafka 3.2.4), JavaMail (javax.mail 1.5.5), Lombok

**Measurable outcomes:**
- Signup response time reduced by ~300–500ms by removing synchronous SMTP call from the User Service flow
- Complete decoupling — Email Service can be restarted, scaled, or replaced without any change to User Service
- Kafka consumer group (`emailServiceGroup`) allows multiple Email Service instances to share the load

---

## B) Project Description

### Responsibility

The Email Service owns all outbound email communication:
- Listens to Kafka topic `sendEmailEvent` (group: `emailServiceGroup`)
- Deserialises the incoming message into a `SendEmailDTO`
- Configures a JavaMail SMTP session (Gmail, SSL, port 465)
- Sends an HTML email to the recipient

### Event-Driven Architecture

```
User Service
    |
    | kafkaTemplate.send("signup-email", sendEmailDTO JSON)
    v
[ Kafka Broker ]  topic: signup-email / sendEmailEvent
    |
    | @KafkaListener(topics="sendEmailEvent", groupId="emailServiceGroup")
    v
Email Service (sendEmailConsumer)
    |
    | EmailUtil.sendEmail(session, toEmail, subject, body)
    v
Gmail SMTP (smtp.gmail.com:465 SSL)
    |
    v
Customer's Inbox
```

### Communication

| Type | Detail |
|---|---|
| Async (inbound) | Kafka consumer — topic `sendEmailEvent`, group `emailServiceGroup` |
| SMTP (outbound) | Gmail SMTP server — `smtp.gmail.com:465` (SSL) |
| REST | No REST endpoints — this service is purely event-driven |

### Configuration

| Property | Value |
|---|---|
| `spring.application.name` | `EmailService` |
| `server.port` | `8081` |
| SMTP host | `smtp.gmail.com` |
| SMTP port | `465` (SSL) |

---

## C) Requirement Gathering

### Functional Requirements

| # | Requirement |
|---|---|
| FR-1 | Consume messages from Kafka topic `sendEmailEvent` |
| FR-2 | Deserialise the Kafka message into `SendEmailDTO` (email, subject, body) |
| FR-3 | Establish a Gmail SMTP session with SSL authentication |
| FR-4 | Send an HTML email to the recipient address from the DTO |
| FR-5 | Log session creation and email send status to console |

### Non-Functional Requirements

| Category | Detail |
|---|---|
| Decoupling | Fully async — User Service does not wait for email delivery; Kafka acts as the buffer |
| Reliability | Kafka consumer group ensures at-least-once delivery; if Email Service is down, messages queue in Kafka |
| Scalability | Multiple Email Service instances can run under the same `emailServiceGroup` — Kafka distributes partitions across them |
| Observability | Console logs for session creation, email sent confirmation, and exceptions via `e.printStackTrace()` |

### Users and Use Cases

| User | Use Cases |
|---|---|
| Customer | Receives welcome email after signup |
| User Service | Publishes signup event to Kafka — no direct dependency on Email Service |
| DevOps | Monitors Email Service logs for delivery failures |

---

## D) Class Diagram

```
sendEmailConsumer  [@Component]
├── mapper: ObjectMapper
├── @KafkaListener(topics="sendEmailEvent", groupId="emailServiceGroup")
└── handleSendEmailEvent(message: String)
    ├── mapper.convertValue(message, SendEmailDTO.class)
    ├── Configure SMTP Properties (host, port, SSL)
    ├── Create Authenticator (Gmail credentials)
    ├── Session.getDefaultInstance(props, auth)
    └── EmailUtil.sendEmail(session, email, subject, body)

EmailUtil  [static utility]
└── sendEmail(session: Session, toEmail: String, subject: String, body: String): void
    ├── MimeMessage with headers (Content-type: text/HTML, UTF-8)
    ├── msg.setFrom("no_reply@example.com")
    ├── msg.setSubject(subject)
    ├── msg.setText(body)
    ├── msg.setRecipients(TO, toEmail)
    └── Transport.send(msg)

SendEmailDTO
├── email: String
├── subject: String
└── body: String
```

---

## E) Database Schema

No database. The Email Service is stateless — it consumes a Kafka event, sends an email, and discards the message. No persistence is required.

In a production system, an `email_audit` table could be added to track delivery status, retry counts, and timestamps.

---

## F) Feature Development: Welcome Email on Signup

### Kafka Event Published by User Service

```json
Topic: signup-email
Message: "Welcome to our platform {\"email\":\"sampath@example.com\",\"subject\":\"Welcome to Our Platform\",\"body\":\"welcome to Scaler\"}"
```

### Consumer Flow

```
1. sendEmailConsumer.handleSendEmailEvent(message) triggered by @KafkaListener

2. Deserialise:
   mapper.convertValue(message, SendEmailDTO.class)
   → email = "sampath@example.com"
   → subject = "Welcome to Our Platform"
   → body = "welcome to Scaler"

3. Configure SMTP:
   props.put("mail.smtp.host", "smtp.gmail.com")
   props.put("mail.smtp.port", "465")
   props.put("mail.smtp.socketFactory.class", "javax.net.ssl.SSLSocketFactory")
   props.put("mail.smtp.auth", "true")

4. Create Authenticator with Gmail credentials

5. Session.getDefaultInstance(props, auth)
   → Logs: "Session created"

6. EmailUtil.sendEmail(session, "sampath@example.com", "Welcome to Our Platform", "welcome to Scaler")
   ├── Creates MimeMessage
   ├── Sets headers, from, subject, body, recipient
   └── Transport.send(msg)
   → Logs: "EMail Sent Successfully!!"
```

### Decoupling Benefit

```
Without Kafka (synchronous):
  Signup → BCrypt → DB save → SMTP call (300-500ms) → Response
  Total: ~600-700ms

With Kafka (asynchronous):
  Signup → BCrypt → DB save → Kafka publish (< 5ms) → Response
  Total: ~100-150ms
  Email Service sends email independently in background
```

### Failure Handling

- If Kafka is down: User Service signup still succeeds; email event is lost (future: outbox pattern)
- If SMTP fails: `e.printStackTrace()` logs the error; Kafka offset is committed (at-least-once — message not retried by default)
- If deserialisation fails: `ObjectMapper.convertValue()` throws exception — logged to console

---

## G) Deployment

### Running Locally

```bash
# Prerequisites: Kafka broker running on localhost:9092
cd EmailService
./mvnw spring-boot:run
```

### Kafka Setup (local)

```bash
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka broker
bin/kafka-server-start.sh config/server.properties

# Create topic (if not auto-created)
bin/kafka-topics.sh --create --topic sendEmailEvent --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### Docker (example)

```dockerfile
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY target/*.jar app.jar
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "app.jar"]
```

### Gmail SMTP Credentials

Currently hardcoded in `sendEmailConsumer` (development only). In production, these must be externalised:

```bash
# Set as environment variables
MAIL_USERNAME=your-email@gmail.com
MAIL_PASSWORD=your-app-password
```

> Gmail requires an **App Password** (not your account password) when 2FA is enabled.

---

## H) Technologies Used

| Technology | Version | Why Used |
|---|---|---|
| Java | 25 | Latest; modern language features |
| Spring Boot | 4.0.2 | Auto-configuration, embedded server |
| Spring Kafka | 3.2.4 | Kafka consumer integration; `@KafkaListener` annotation-driven consumption |
| Apache Kafka | (external broker) | Async message queue — decouples email sending from signup flow |
| JavaMail (javax.mail) | 1.5.5 | SMTP email sending via Gmail SSL |
| Jackson ObjectMapper | (Boot managed) | Deserialises Kafka message JSON into `SendEmailDTO` |
| Lombok | Latest | Reduces boilerplate |

---

## I) References

- Spring Kafka Reference — https://docs.spring.io/spring-kafka/reference/ (accessed July 2025)
- Apache Kafka Documentation — https://kafka.apache.org/documentation/ (accessed July 2025)
- JavaMail API — https://javaee.github.io/javamail/ (accessed July 2025)
- Gmail SMTP Settings — https://support.google.com/mail/answer/7126229 (accessed July 2025)
- Microservices Patterns (Messaging) — https://microservices.io/patterns/communication-style/messaging.html (accessed July 2025)
- Event-Driven Architecture — https://aws.amazon.com/event-driven-architecture/ (accessed July 2025)
