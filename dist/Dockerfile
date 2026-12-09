# One image with the proxy, the distributed coordinator and the demo.
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY third_party ./third_party
RUN go mod download
COPY . .
RUN mkdir /out && CGO_ENABLED=0 go build -o /out/ ./cmd/branchmysql ./cmd/bmdcoord ./cmd/bmddemo

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/ /usr/local/bin/
