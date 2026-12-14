# syntax=docker/dockerfile:1
FROM golang:1.24 AS go-builder

WORKDIR /go/src/app

# rtlamr is pinned: v0.9.5+ switched to slog logging and v0.9.6 pulled in a new
# rtltcp client; v0.9.4 is the version this add-on has been validated against.
# rtl-sdr (librtlsdr + rtl_tcp) is pinned to a release tag so rebuilds don't
# silently pick up a new master. v2.0.3 includes 65f0658 "Fix application hang
# on USB transfer errors".
ARG RTLSDR_VERSION=v2.0.3
RUN go install github.com/bemasher/rtlamr@v0.9.4 \
    && apt-get update \
    && apt-get install -y libusb-1.0-0-dev build-essential git cmake \
    && git clone --depth 1 --branch ${RTLSDR_VERSION} https://gitea.osmocom.org/sdr/rtl-sdr.git \
    && cd rtl-sdr \
    && mkdir build && cd build \
    && cmake .. -DDETACH_KERNEL_DRIVER=ON -DENABLE_ZEROCOPY=OFF -Wno-dev \
    && make \
    && make install

FROM python:3.14-slim

ARG BUILD_VERSION
ARG BUILD_ARCH

ENV VIRTUAL_ENV=/opt/venv
RUN python3 -m venv $VIRTUAL_ENV
ENV PATH="$VIRTUAL_ENV/bin:$PATH"

COPY --from=go-builder /usr/local/lib/librtl* /lib/
COPY --from=go-builder /go/bin/rtlamr* /usr/bin/
COPY --from=go-builder /usr/local/bin/rtl* /usr/bin/
COPY requirements.txt /tmp
COPY ./app/ $VIRTUAL_ENV/app/

RUN apt-get update \
    && apt-get install -o Dpkg::Options::="--force-confnew" -y \
      libusb-1.0-0 \
      coreutils \
    && apt-get --purge autoremove -y \
    && apt-get clean \
    && find /var/lib/apt/lists/ -type f -delete \
    && pip install -r /tmp/requirements.txt \
    && rm -rf /usr/share/doc /tmp/requirements.txt

LABEL \
    io.hass.version="${BUILD_VERSION}" \
    io.hass.type="addon" \
    io.hass.arch="${BUILD_ARCH}"

STOPSIGNAL SIGTERM

ENTRYPOINT ["python", "/opt/venv/app/rtlamr2mqtt.py"]
