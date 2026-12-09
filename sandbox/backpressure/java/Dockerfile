FROM eclipse-temurin:21-jdk-jammy AS build
WORKDIR /src
COPY Simulate.java .
RUN javac Simulate.java

FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
COPY --from=build /src/*.class .
ENTRYPOINT ["java", "Simulate"]
