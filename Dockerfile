# Multi-stage build: the SDK image compiles, the small runtime image runs as a non-root user.
FROM mcr.microsoft.com/dotnet/sdk:11.0 AS build
WORKDIR /src
COPY . .
RUN dotnet restore src/PaygoLedger.Api/PaygoLedger.Api.csproj
RUN dotnet publish src/PaygoLedger.Api/PaygoLedger.Api.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_URLS=http://+:8080
EXPOSE 8080
USER $APP_UID
ENTRYPOINT ["dotnet", "PaygoLedger.Api.dll"]
