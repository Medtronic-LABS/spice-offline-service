# Offline Service

## Overview
The Offline Service is a critical microservice in the MDT Labs platform that handles data synchronization between offline and online modes. It manages data persistence, synchronization, and conflict resolution for mobile applications operating in areas with limited or no internet connectivity. The service ensures data consistency and integrity across the platform while providing robust offline capabilities.

## Technologies Used
- Java 21
- Spring Boot 3.2.1
- Spring Cloud 2023.0.0
- Spring Cloud Stream
- Spring Cloud AWS
- PostgreSQL
- Redis
- AWS SQS
- RabbitMQ
- AWS S3
- SpringDoc OpenAPI (Swagger)
- JUnit 5
- JaCoCo (Code Coverage)
- Lombok

## Prerequisites
- Java 21 or higher
- Maven 3.6.x or higher
- PostgreSQL database
- Redis server
- AWS account with appropriate permissions
- RabbitMQ server
- Access to other microservices (auth-service, spice-service, etc.)

## Project Structure
```
offline-service/
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/mdtlabs/coreplatform/offlineservice/
│   │   │       ├── apiinterface/     # API interfaces
│   │   │       ├── common/           # Common utilities
│   │   │       ├── consumer/         # Message consumers
│   │   │       ├── helper/           # Helper classes
│   │   │       ├── message/          # Message handling
│   │   │       ├── offlinesync/      # Offline sync logic
│   │   │       ├── producer/         # Message producers
│   │   │       ├── AwsS3Config.java
│   │   │       ├── AwsSqsConfig.java
│   │   │       ├── FeignConfig.java
│   │   │       ├── GzipDecompressingFilter.java
│   │   │       ├── OfflineServiceMain.java
│   │   │       └── SecurityConfiguration.java
│   │   └── resources/
│   │       ├── application.yml
│   │       └── logback-spring.xml
│   └── test/                         # Test cases
└── pom.xml
```

## Setup & Build Instructions

1. Clone the repository
2. Navigate to the offline-service directory
3. Build the project:
```bash
mvn clean install
```

## Configuration
The service requires the following environment variables:

### Database
- DATABASE_URL
- DATABASE_USERNAME
- DATABASE_PASSWORD

### Redis
- REDIS_HOST
- REDIS_PORT

### AWS Configuration
- AWS_ACCESS_KEY
- AWS_SECRET_KEY
- AWS_REGION
- AWS_ENVIRONMENT
- BUCKET_NAME (preferred; S3_BUCKET_NAME still works as fallback)
- CONSENT_FORM_BUCKET_FOLDER
- SQS_REQUEST_QUEUE_URL
- SQS_RESPONSE_QUEUE_URL
- SQS_REQUEST_QUEUE_NAME
- SQS_RESPONSE_QUEUE_NAME

### RabbitMQ Configuration
- RABBIT_MQ_HOST
- RABBIT_MQ_PORT
- RABBIT_MQ_USERNAME
- RABBIT_MQ_PASSWORD
- RABBIT_MQ_EXCHANGE_NAME
- RABBIT_MQ_GROUP
- RABBIT_PRODUCER_CHANNEL
- RABBIT_CONSUMER_CHANNEL

### Service URLs
- AUTH_SERVICE
- SPICE_SERVICE
- CQL_SERVICE
- ADMIN_SERVICE

### Other Configuration
- IS_AWS_SQS_ENABLED
- IS_RABBITMQ_SQS_ENABLED
- SMART_ANC_ENABLED
- JOB_USER_NAME
- JOB_USER_PASSWORD
- AUTH_TOKEN_TIME_LIMIT_IN_MINUTES

## Integration Points
- PostgreSQL database for data persistence
- Redis for caching
- AWS S3 for file storage
- AWS SQS for message queuing
- RabbitMQ for message queuing
- Other microservices:
  - Auth Service
  - SPICE Service
  - CQL Service
  - Admin Service

## Message Queue Configuration
The service supports both AWS SQS and RabbitMQ for message queuing:

### AWS SQS
- Request and response queues
- Configurable queue URLs and names
- AWS credentials and region configuration

### RabbitMQ
- Producer and consumer channels
- Exchange configuration
- Queue groups
- Connection settings

## Testing
The project uses JUnit 5 for testing and JaCoCo for code coverage.

To run tests:
```bash
mvn test
```

To generate code coverage report:
```bash
mvn verify
```

## Security
- JWT-based authentication
- Spring Security integration
- Role-based access control
- AWS IAM integration
- Secure file storage

## Logging
- Logback configuration for structured logging
- Log rotation with max history of 30 days
- Total size cap of 3GB
- Separate console and file patterns
- Log file location: ./log/SpiceApplicationLog.log

## Contributing

Contributions are welcome. Please read [CONTRIBUTING.md](CONTRIBUTING.md) first; commits are signed off under the DCO.
1. Follow the existing code style
2. Write unit tests for new features
3. Update documentation as needed
4. Ensure all tests pass before submitting PR
5. Maintain code coverage standards

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
