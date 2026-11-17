FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /source
COPY pom.xml .
COPY common/pom.xml common/pom.xml
COPY producer/pom.xml producer/pom.xml
COPY flink-jobs/pom.xml flink-jobs/pom.xml
COPY dashboard/pom.xml dashboard/pom.xml
COPY common/src common/src
COPY producer/src producer/src
COPY flink-jobs/src flink-jobs/src
COPY dashboard/src dashboard/src
RUN --mount=type=cache,target=/root/.m2 mvn -B package -DskipTests

FROM flink:2.2.1-scala_2.12-java21@sha256:d1e289a944eca9e23f3ab3bf1ad318dcd2a0382ed5c2a8fa9327d0e5931cab45 AS flink
COPY --from=build /source/flink-jobs/target/flink-jobs-1.0.0.jar /opt/flink/usrlib/aeroradar.jar

FROM eclipse-temurin:21-jre-jammy AS producer
WORKDIR /app
COPY --from=build /source/producer/target/producer-1.0.0.jar /app/producer.jar
ENV JAVA_TOOL_OPTIONS="-Xms48m -Xmx160m"
ENTRYPOINT ["java","-jar","/app/producer.jar"]

FROM eclipse-temurin:21-jre-jammy AS dashboard
WORKDIR /app
RUN groupadd --gid 10001 app && useradd --uid 10001 --gid app --no-create-home app
COPY --from=build /source/dashboard/target/dashboard-1.0.0.jar /app/app.jar
USER 10001:10001
ENV JAVA_TOOL_OPTIONS="-Xms128m -Xmx384m"
EXPOSE 5103
ENTRYPOINT ["java","-jar","/app/app.jar"]
