# Expects dist/linux-amd64/systole and dist/linux-arm64/systole, which the release workflow builds.
FROM alpine:3.24 AS files
RUN apk add --no-cache ca-certificates tzdata && mkdir /data
ARG TARGETARCH
COPY dist/linux-${TARGETARCH}/systole /systole
RUN chmod 755 /systole

FROM scratch
COPY --from=files /usr/share/zoneinfo /usr/share/zoneinfo
# Only for --allow-unaudited-tls.
COPY --from=files /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=files --chown=65532:65532 /data /data
COPY --from=files /systole /systole
COPY apps/systole/web/anton-OFL.txt /LICENSE-Anton.txt
USER 65532:65532
VOLUME /data
EXPOSE 7717
# Listening beyond localhost needs SYSTOLE_TOKEN, or the server refuses to start.
ENTRYPOINT ["/systole"]
CMD ["serve", "--addr", "0.0.0.0:7717", "--data", "/data/systole.db"]
