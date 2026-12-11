FROM eclipse-temurin:17-jre-jammy

WORKDIR /app

COPY target/ms-documentos-consumer-1.0.0.jar app.jar

EXPOSE 8082

ENTRYPOINT ["java", "-jar", "app.jar"]
