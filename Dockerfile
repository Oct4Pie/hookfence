FROM python:3.13-slim AS receiver
WORKDIR /fixture
COPY scripts/receiver.py receiver.py
CMD ["python", "/fixture/receiver.py"]

FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml checkstyle.xml ./
COPY .mvn/settings.xml .mvn/settings.xml
RUN mvn -B -ntp -s .mvn/settings.xml -DskipTests dependency:go-offline
COPY src src
RUN mvn -B -ntp -s .mvn/settings.xml -DskipTests package

FROM eclipse-temurin:21-jre AS runtime
WORKDIR /app
COPY --from=build /src/target/relay.jar /app/relay.jar
COPY infra/aws/rds-ca.pem /app/rds-ca.pem
USER 10001:10001
EXPOSE 8080 8081
ENTRYPOINT ["java", "-jar", "/app/relay.jar"]
