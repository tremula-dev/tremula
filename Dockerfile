# docker build -t taskhive .
FROM crystallang/crystal:1.22.3 AS build

WORKDIR /src
# These change less often than the rest.
COPY shard.yml shard.lock ./
COPY vendor vendor
RUN shards install --production --frozen
COPY src src
RUN crystal build src/cli.cr -o /usr/local/bin/taskhive -Dexecution_context --release --no-debug

# The same release as the image above is based on, whose libraries the program needs.
FROM ubuntu:26.04
RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates libgc1 libpcre2-8-0 libssl3t64 libyaml-0-2 libxml2-16 zlib1g \
  && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/taskhive /usr/local/bin/taskhive
# Fails if a library is missing.
RUN ["taskhive", "--version"]
# The journal is in the working directory. Mount a volume here, so that it survives when the
# container is replaced.
RUN groupadd --gid 10001 taskhive \
  && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /var/lib/taskhive --shell /usr/sbin/nologin taskhive \
  && install -d -o taskhive -g taskhive -m 700 /var/lib/taskhive
# Kubernetes can only tell from a number that this isn't root.
USER 10001:10001
WORKDIR /var/lib/taskhive
VOLUME /var/lib/taskhive
# Nothing could connect otherwise. It only starts with `--acl-file`, or with `--allow-unauthenticated` if everybody
# who can reach the port may read and write everything. Use TLS as well if the network isn't trusted.
ENV TASKHIVE_HOST=0.0.0.0
# The garbage collector returns memory that one collection found unused, instead of after six. It keeps
# up to twice as much otherwise when large values are replaced all the time.
ENV GC_UNMAP_THRESHOLD=1
EXPOSE 7420
# With TLS or another port, replace this: --health-cmd "taskhive shell --tls-ca=... -e ping"
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s CMD ["taskhive", "shell", "-e", "ping"]
ENTRYPOINT ["taskhive"]
