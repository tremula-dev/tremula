# A program for Linux that needs no libraries:
#
#   docker buildx build --file deploy/release.Dockerfile --output type=local,dest=bin .
FROM crystallang/crystal:1.22.3-alpine AS build
WORKDIR /src
COPY shard.yml shard.lock ./
COPY vendor vendor
RUN shards install --production --frozen
COPY src src
RUN crystal build src/cli.cr -o /taskhive -Dexecution_context --release --no-debug --static

FROM scratch
COPY --from=build /taskhive /taskhive
