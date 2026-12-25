# Until the shards that TaskHive depends on are published, their checkouts have to be next
# to it, and are part of the build context:
#
#   docker build -t taskhive -f taskhive/Dockerfile ..
FROM crystallang/crystal:1.22.3 AS build

COPY pathological /src/pathological
COPY object-store /src/object-store
COPY taskhive /src/taskhive
WORKDIR /src/taskhive
RUN shards install --production \
  && crystal build src/cli.cr -o /usr/local/bin/taskhive -Dexecution_context --release --no-debug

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
RUN useradd --system --user-group taskhive \
  && install -d -o taskhive -g taskhive -m 700 /var/lib/taskhive
USER taskhive
WORKDIR /var/lib/taskhive
VOLUME /var/lib/taskhive
# This listens on all interfaces, because nothing could connect otherwise. It only starts
# with `--acl`, or with `--allow-unauthenticated` if everybody who can reach the port may read and write
# everything. Use TLS as well if the network isn't trusted.
EXPOSE 7420
ENTRYPOINT ["taskhive", "--host", "0.0.0.0"]
