# Contributing

1. Fork this repository and create a feature branch from `master`.
2. Ensure changes pass formatting, static analysis, and race-enabled tests:
   ```bash
   gofmt -w .
   go vet ./...
   go test -race ./...
   ```
3. Keep pull requests focused and document any API or Protobuf schema changes.
