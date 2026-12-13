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
# No storage decision lives in the image: the data store is chosen at run time (Registry__Storage__Provider and, for sqlite,
# Registry__Storage__ConnectionString). See docs/registry-docker.md.
ENV ASPNETCORE_HTTP_PORTS=8080
COPY --from=build /out/ .
# An empty directory the unprivileged user owns, so a volume mounted at /data is writable by it. Nothing uses it unless a file-based
# provider is configured to; there is deliberately no VOLUME, so a deployment that mounts nothing gets no anonymous volume.
RUN mkdir -p /data && chown -R $APP_UID:$APP_UID /data
USER $APP_UID
EXPOSE 8080
ENTRYPOINT ["dotnet", "PolyTransit.ContractRegistry.Api.dll"]
