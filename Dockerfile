# --- Build stage: compile and package with the Maven wrapper ---
FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace
COPY mvnw pom.xml ./
COPY .mvn .mvn
# Download dependencies in their own layer, so code changes do not re-download them.
RUN ./mvnw -B -q dependency:go-offline
COPY src src
RUN ./mvnw -B -q -DskipTests package && cp target/hookrelay-*.jar app.jar

# --- Run stage: only the JRE and the jar, running as a non-root user ---
FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S hookrelay && adduser -S hookrelay -G hookrelay
WORKDIR /app
COPY --from=build /workspace/app.jar app.jar
USER hookrelay
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
