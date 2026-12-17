# Contract Registry API image: the one way to build the registry (docker-compose.yml, docker-compose.registry.yml, CI and the docs all use it).
# Build from the repository root:
#   docker build -f dotnet/src/PolyTransit.ContractRegistry.Api/Dockerfile -t polytransit-registry .
# The build stage runs on the build host's own architecture (the published output is portable: UseAppHost=false), so a multi-platform build needs no emulation of the compiler.
# Optional build arguments feed the OCI labels: --build-arg VERSION=... --build-arg REVISION=$(git rev-parse HEAD) --build-arg CREATED=$(date -u +%FT%TZ)
FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
# Restore first, from the project files alone, so a source change does not invalidate the package layer.
COPY dotnet/Directory.Build.props dotnet/Directory.Build.props
COPY dotnet/src/PolyTransit.Abstractions/PolyTransit.Abstractions.csproj dotnet/src/PolyTransit.Abstractions/
COPY dotnet/src/PolyTransit.ContractRegistry.Api/PolyTransit.ContractRegistry.Api.csproj dotnet/src/PolyTransit.ContractRegistry.Api/
RUN dotnet restore dotnet/src/PolyTransit.ContractRegistry.Api/PolyTransit.ContractRegistry.Api.csproj
COPY dotnet/src/PolyTransit.Abstractions/ dotnet/src/PolyTransit.Abstractions/
COPY dotnet/src/PolyTransit.ContractRegistry.Api/ dotnet/src/PolyTransit.ContractRegistry.Api/
RUN dotnet publish --no-restore dotnet/src/PolyTransit.ContractRegistry.Api/PolyTransit.ContractRegistry.Api.csproj \
    -c Release -o /out /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
ARG VERSION=0.0.0-dev
ARG REVISION=unknown
ARG CREATED=unknown
LABEL org.opencontainers.image.title="PolyTransit Contract Registry" \
      org.opencontainers.image.description="The PolyTransit contract registry API. Storage, authentication and notifications are configured at run time." \
      org.opencontainers.image.source="https://github.com/tomlazelle/PolyTransitProject" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.created="${CREATED}"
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
# /health answers 200 when the process is up. The base image has no curl or wget, so the probe is a plain TCP request from bash.
# It follows ASPNETCORE_HTTP_PORTS (its first port). Set the port with that variable only: ASPNETCORE_URLS would move the listener
# but not the probe.
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=12 \
  CMD ["bash", "-c", "p=${ASPNETCORE_HTTP_PORTS%%;*}; exec 3<>/dev/tcp/127.0.0.1/${p:-8080} && printf 'GET /health HTTP/1.0\\r\\n\\r\\n' >&3 && head -n1 <&3 | grep -q 200"]
ENTRYPOINT ["dotnet", "PolyTransit.ContractRegistry.Api.dll"]
