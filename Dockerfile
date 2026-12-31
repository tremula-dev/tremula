# docker build -t tremula .
FROM crystallang/crystal:1.22.3 AS build

WORKDIR /src
# These change less often than the rest.
COPY shard.yml shard.lock ./
RUN shards install --production --frozen
COPY src src
RUN crystal build src/cli.cr -o /usr/local/bin/tremula -Dexecution_context --release --no-debug

# The same release as the image above is based on, whose libraries the program needs.
FROM ubuntu:26.04
# The base image is only built again from time to time, so it may lack fixes that are out already. Pebble comes with it and
# belongs to no package, so nothing would update that. It starts services, which nobody needs here.
RUN apt-get update \
  && apt-get upgrade -y \
  && apt-get install -y --no-install-recommends ca-certificates libgc1 libpcre2-8-0 libssl3t64 libyaml-0-2 libxml2-16 zlib1g \
  && rm -rf /var/lib/apt/lists/* \
  && rm -f /usr/bin/pebble
COPY --from=build /usr/local/bin/tremula /usr/local/bin/tremula
# Fails if a library is missing.
RUN ["tremula", "--version"]
# The journal is in the working directory. Mount a volume here, so that it survives when the
# container is replaced.
RUN groupadd --gid 10001 tremula \
  && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /var/lib/tremula --shell /usr/sbin/nologin tremula \
  && install -d -o tremula -g tremula -m 700 /var/lib/tremula
# Kubernetes can only tell from a number that this isn't root.
USER 10001:10001
WORKDIR /var/lib/tremula
VOLUME /var/lib/tremula
# Nothing could connect otherwise. It only starts with `--acl-file`, or with `--allow-unauthenticated` if everybody
# who can reach the port may read and write everything. Use TLS as well if the network isn't trusted.
ENV TREMULA_HOST=0.0.0.0
# The garbage collector returns memory that one collection found unused, instead of after six. It keeps
# up to twice as much otherwise when large values are replaced all the time.
ENV GC_UNMAP_THRESHOLD=1
EXPOSE 7420
# With TLS or another port, replace this: --health-cmd "tremula shell --tls-ca=... -e ping"
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s CMD ["tremula", "shell", "-e", "ping"]
ENTRYPOINT ["tremula"]
