FROM eclipse-temurin:21-jre
COPY *-SNAPSHOT.jar /app.jar
ENTRYPOINT ["java","-XX:ActiveProcessorCount=2","-Xmx256m","-jar","/app.jar"]
