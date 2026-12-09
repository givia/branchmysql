# One image with the proxy, the trace coordinator and the demo services.
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY third_party ./third_party
RUN go mod download
COPY . .
RUN mkdir /out && CGO_ENABLED=0 go build -o /out/ ./cmd/branchmysql ./cmd/bmcoord ./cmd/bmdemo

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/ /usr/local/bin/
