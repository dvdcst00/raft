# Build context is the repository root (see docker-compose.yml).
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src

COPY Directory.Build.props ./
COPY Raft.Domain/ Raft.Domain/
COPY Raft.Consensus/ Raft.Consensus/
COPY Raft.Infrastructure/ Raft.Infrastructure/
COPY Raft.Node/ Raft.Node/

RUN dotnet restore Raft.Node/Raft.Node.csproj
RUN dotnet publish Raft.Node/Raft.Node.csproj -c Release -o /out

FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /out .
EXPOSE 8080
ENTRYPOINT ["dotnet", "Raft.Node.dll"]
