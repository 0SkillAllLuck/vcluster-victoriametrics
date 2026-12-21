FROM --platform=$BUILDPLATFORM cgr.dev/chainguard/go:latest@sha256:f8fda60027ffbcb6beae29a71e6abc21baa4fa5c62997dc33c8f2e3d1b310890 AS build
WORKDIR /src
COPY go.mod go.sum ./
ENV GOTOOLCHAIN=local
RUN test "$(go env GOVERSION)" = "$(awk '/^toolchain / {print $2}' go.mod)" && go mod download
COPY *.go ./
ARG TARGETOS TARGETARCH
RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/plugin .

# vCluster runs sh -c 'cp -r /plugin /plugins/<name>' in the init container.
FROM cgr.dev/chainguard/busybox:latest@sha256:5cc325df5c1f18981560c1fdd8284a342e8d30d653537e963c64a05d6b6ac0a3
LABEL org.opencontainers.image.title="vcluster-victoriametrics" \
      org.opencontainers.image.source="https://github.com/0SkillAllLuck/vcluster-victoriametrics" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.description="Scoped VictoriaMetrics, VictoriaLogs and VictoriaTraces access for vCluster tenants"
COPY --from=build --chmod=0555 /out/plugin /plugin/plugin
COPY LICENSE /usr/share/licenses/vcluster-victoriametrics/LICENSE
USER 65532:65532
ENTRYPOINT ["/plugin/plugin"]
