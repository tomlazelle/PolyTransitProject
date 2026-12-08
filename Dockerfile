# One parameterized image recipe for every runnable project in this repo:
#   docker build --build-arg PROJECT=samples/Sample.Producer --build-arg ASSEMBLY=Sample.Producer.dll .
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG PROJECT
WORKDIR /src
COPY dotnet/Directory.Build.props ./
COPY dotnet/src ./src
COPY dotnet/samples ./samples
RUN dotnet publish "${PROJECT}" -c Release -o /app

FROM mcr.microsoft.com/dotnet/aspnet:11.0 AS runtime
ARG ASSEMBLY
ENV APP_ASSEMBLY=${ASSEMBLY}
WORKDIR /app
COPY --from=build /app .
ENTRYPOINT ["sh", "-c", "exec dotnet \"$APP_ASSEMBLY\""]
