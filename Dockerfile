# One file for all .NET services: docker build --build-arg PROJECT=Clickstream.Writer .
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG PROJECT
WORKDIR /src
COPY Directory.Build.props .
COPY docs/contracts/schemas docs/contracts/schemas
COPY src src
RUN dotnet publish src/$PROJECT -c Release -o /app

FROM mcr.microsoft.com/dotnet/aspnet:10.0
ARG PROJECT
WORKDIR /app
COPY --from=build /app .
ENV APP_DLL=$PROJECT.dll
RUN mkdir -p /data && chown $APP_UID /data
USER $APP_UID
ENTRYPOINT ["sh", "-c", "exec dotnet $APP_DLL"]
