FROM golang:1.21-alpine AS build
RUN apk add --no-cache git
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -o /raptyra-csi-driver .

FROM alpine:3.19
RUN apk add --no-cache nvme-cli e2fsprogs xfsprogs blkid util-linux
COPY --from=build /raptyra-csi-driver /usr/local/bin/raptyra-csi-driver
ENTRYPOINT ["/usr/local/bin/raptyra-csi-driver"]
