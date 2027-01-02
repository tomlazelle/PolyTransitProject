# Operations dashboard image: the API host and the React app it serves from the same origin (docs/dashboard-docker.md).
# Build from the repository root:
#   docker build -f dotnet/src/PolyTransit.Dashboard.Api/Dockerfile -t polytransit-dashboard .
# Both build stages run on the build host's own architecture (the web bundle and the published .NET output are portable: UseAppHost=false), so a multi-platform build needs no emulation.
# Optional build arguments feed the OCI labels: --build-arg VERSION=... --build-arg REVISION=$(git rev-parse HEAD) --build-arg CREATED=$(date -u +%FT%TZ)

# Stage 1: the web app. `npm run build` is the project's own gate (lint, types, production build, bundle scan) and writes into the host's web root.
FROM --platform=$BUILDPLATFORM node:22-alpine AS web
WORKDIR /src/dashboard/web
COPY dashboard/web/package.json dashboard/web/package-lock.json ./
RUN npm ci
COPY dashboard/web/ ./
RUN npm run build

# Stage 2: the host. Restore first, from the project files alone, so a source change does not invalidate the package layer.
FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY dotnet/Directory.Build.props dotnet/Directory.Build.props
COPY dotnet/src/PolyTransit.Abstractions/PolyTransit.Abstractions.csproj dotnet/src/PolyTransit.Abstractions/
COPY dotnet/src/PolyTransit.RabbitMQ/PolyTransit.RabbitMQ.csproj dotnet/src/PolyTransit.RabbitMQ/
COPY dotnet/src/PolyTransit.AzureServiceBus/PolyTransit.AzureServiceBus.csproj dotnet/src/PolyTransit.AzureServiceBus/
COPY dotnet/src/PolyTransit.AwsSnsSqs/PolyTransit.AwsSnsSqs.csproj dotnet/src/PolyTransit.AwsSnsSqs/
COPY dotnet/src/PolyTransit.Client/PolyTransit.Client.csproj dotnet/src/PolyTransit.Client/
COPY dotnet/src/PolyTransit.ContractRegistry.Client/PolyTransit.ContractRegistry.Client.csproj dotnet/src/PolyTransit.ContractRegistry.Client/
COPY dotnet/src/PolyTransit.Dashboard.Providers/PolyTransit.Dashboard.Providers.csproj dotnet/src/PolyTransit.Dashboard.Providers/
COPY dotnet/src/PolyTransit.Dashboard.Audit/PolyTransit.Dashboard.Audit.csproj dotnet/src/PolyTransit.Dashboard.Audit/
COPY dotnet/src/PolyTransit.Dashboard.Api/PolyTransit.Dashboard.Api.csproj dotnet/src/PolyTransit.Dashboard.Api/
RUN dotnet restore dotnet/src/PolyTransit.Dashboard.Api/PolyTransit.Dashboard.Api.csproj
COPY dotnet/src/PolyTransit.Abstractions/ dotnet/src/PolyTransit.Abstractions/
COPY dotnet/src/PolyTransit.RabbitMQ/ dotnet/src/PolyTransit.RabbitMQ/
COPY dotnet/src/PolyTransit.AzureServiceBus/ dotnet/src/PolyTransit.AzureServiceBus/
COPY dotnet/src/PolyTransit.AwsSnsSqs/ dotnet/src/PolyTransit.AwsSnsSqs/
COPY dotnet/src/PolyTransit.Client/ dotnet/src/PolyTransit.Client/
COPY dotnet/src/PolyTransit.ContractRegistry.Client/ dotnet/src/PolyTransit.ContractRegistry.Client/
COPY dotnet/src/PolyTransit.Dashboard.Providers/ dotnet/src/PolyTransit.Dashboard.Providers/
COPY dotnet/src/PolyTransit.Dashboard.Audit/ dotnet/src/PolyTransit.Dashboard.Audit/
# The audit project embeds the schema script the docs publish.
COPY docs/dashboard-audit-postgres.sql docs/dashboard-audit-postgres.sql
COPY dotnet/src/PolyTransit.Dashboard.Api/ dotnet/src/PolyTransit.Dashboard.Api/
# The web root is the build stage's output only (a wwwroot in the build context is ignored, see .dockerignore).
COPY --from=web /src/dotnet/src/PolyTransit.Dashboard.Api/wwwroot/ dotnet/src/PolyTransit.Dashboard.Api/wwwroot/
RUN dotnet publish --no-restore dotnet/src/PolyTransit.Dashboard.Api/PolyTransit.Dashboard.Api.csproj \
    -c Release -o /out /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
ARG VERSION=0.0.0-dev
ARG REVISION=unknown
ARG CREATED=unknown
LABEL org.opencontainers.image.title="PolyTransit Operations Dashboard" \
      org.opencontainers.image.description="The PolyTransit operations dashboard: failed messages, queue counts and the contract catalog for RabbitMQ, Azure Service Bus and AWS SNS/SQS. Sign-in, environments, brokers and the audit store are configured at run time." \
      org.opencontainers.image.source="https://github.com/tomlazelle/PolyTransitProject" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.created="${CREATED}"
WORKDIR /app
# Nothing about who may sign in, which brokers to reach or where the audit log lives is in the image: the host has no defaults for any of it and refuses to start without it.
ENV ASPNETCORE_HTTP_PORTS=8080
COPY --from=build /out/ .
USER $APP_UID
EXPOSE 8080
# /health answers 200 (anonymously) once the host has started, which it only does with a complete, valid configuration. The base image has no curl or wget, so the probe is a plain TCP request from bash.
# It follows ASPNETCORE_HTTP_PORTS (its first port). Set the port with that variable only: ASPNETCORE_URLS would move the listener but not the probe.
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=12 \
  CMD ["bash", "-c", "p=${ASPNETCORE_HTTP_PORTS%%;*}; exec 3<>/dev/tcp/127.0.0.1/${p:-8080} && printf 'GET /health HTTP/1.0\\r\\n\\r\\n' >&3 && head -n1 <&3 | grep -q 200"]
ENTRYPOINT ["dotnet", "PolyTransit.Dashboard.Api.dll"]
