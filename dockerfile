FROM maven:3.8-openjdk-11
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn dependency:go-offline
CMD ["mvn", "clean", "compile", "exec:java", "-Dexec.mainClass=com.example.KafkaStreamsApp"]