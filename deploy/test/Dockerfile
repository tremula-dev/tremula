# The load generator for kubernetes.sh. Built from the root of the repository, like the image itself.
ARG IMAGE=taskhive:test
FROM crystallang/crystal:1.22.3 AS build
WORKDIR /src
COPY shard.yml shard.lock ./
COPY vendor vendor
RUN shards install --production --frozen
COPY src src
COPY deploy/test/load.cr deploy/test/load.cr
RUN crystal build deploy/test/load.cr -o /usr/local/bin/load -Dexecution_context

FROM ${IMAGE}
COPY --from=build /usr/local/bin/load /usr/local/bin/load
ENTRYPOINT ["load"]
