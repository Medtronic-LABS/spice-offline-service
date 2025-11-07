FROM eclipse-temurin:21-jdk-jammy
ADD target/*.jar offline-service
ENTRYPOINT ["java", "-jar","offline-service"]
EXPOSE 80
