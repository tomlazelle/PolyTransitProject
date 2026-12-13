# Standalone Contract Registry API image.
# Build from the repository root:
#   docker build -f dotnet/src/PolyTransit.ContractRegistry.Api/Dockerfile -t polytransit-registry .
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY dotnet/Directory.Build.props dotnet/Directory.Build.props
COPY dotnet/src/ dotnet/src/
RUN dotnet publish dotnet/src/PolyTransit.ContractRegistry.Api/PolyTransit.ContractRegistry.Api.csproj \
    -c Release -o /out /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
ENV ASPNETCORE_HTTP_PORTS=8080 \
    ConnectionStrings__Registry="Data Source=/data/contracts.db"
COPY --from=build /out/ .
RUN mkdir -p /data && chown -R $APP_UID:$APP_UID /data
USER $APP_UID
EXPOSE 8080
VOLUME ["/data"]
ENTRYPOINT ["dotnet", "PolyTransit.ContractRegistry.Api.dll"]
