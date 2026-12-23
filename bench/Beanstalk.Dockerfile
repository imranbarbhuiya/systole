FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf AS build
RUN apk add --no-cache build-base
WORKDIR /src
ADD --checksum=sha256:26292dcdc0a7011d2f8ad968612f2cd8b2ef07687224876015399ae85e9e5263 https://codeload.github.com/beanstalkd/beanstalkd/tar.gz/refs/tags/v1.13 source.tar.gz
RUN tar xzf source.tar.gz --strip-components=1 && make USE_SYSTEMD=no CFLAGS="-O2 -std=gnu17" LDFLAGS=-static && strip beanstalkd
FROM alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf
COPY --from=build /src/beanstalkd /beanstalkd
