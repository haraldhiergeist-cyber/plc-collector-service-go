# Development and publishing

This repository is the public source of the PLC collector. Building and unit
testing the collector does not require the Sharvester Kubernetes environment.

## Local workflow

```bash
go test ./...
go build -o plc-collector ./cmd/plc-collector
docker build -t plc-collector:local .
```

Use a local `*.local.json` configuration for site-specific PLC and gateway
settings. Never commit passwords, tokens, private keys, live PLC connection
details, or kubeconfigs. Example addresses are documentation-only.

## CI/CD

The included `.gitlab-ci.yml` is used by a separately configured private
GitLab instance. It runs tests, builds the Go binary, and publishes a
container image to a private Harbor registry using protected CI variables.
The private runner, Harbor credentials, and deployment environment are not
included in this public repository.

GitHub is the public source repository; pushing here does not deploy to
Kubernetes or automatically synchronize a private GitLab working copy.
Keep both remotes synchronized intentionally when continuing development.

The module import path is:

`github.com/haraldhiergeist-cyber/plc-collector-service-go`

## Vector example

The bundled `deploy/vector/vector.yaml` is a reference configuration
routing readings and heartbeats into separate Kafka topics. Review it and
run `vector validate` before using it. It is not automatically deployed.
