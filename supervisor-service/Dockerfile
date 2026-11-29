FROM eclipse-temurin:17-jre
COPY target/supervisor-service-0.0.1-SNAPSHOT.jar app.jar
EXPOSE 8081
# memoire limitee : 9 JVM + Kafka doivent tenir dans la machine virtuelle Docker
ENTRYPOINT ["java", "-Xmx160m", "-XX:+UseSerialGC", "-XX:TieredStopAtLevel=1", "-jar", "app.jar"]
