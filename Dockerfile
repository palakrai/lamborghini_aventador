FROM maven:3.9.9-eclipse-temurin-21 AS build

WORKDIR /build

COPY pom.xml ./
RUN mvn -DskipTests dependency:go-offline

COPY src ./src
RUN mvn -DskipTests clean package

FROM eclipse-temurin:21-jre

WORKDIR /app

RUN mkdir -p /app/output /app/logs

COPY --from=build /build/target/stream-processor-*.jar /app/app.jar

EXPOSE 8080

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:29092

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
