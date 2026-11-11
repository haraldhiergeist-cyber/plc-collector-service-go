# Start in the private GitLab

This archive was generated locally. The private, self-hosted GitLab is NOT connected to this ChatGPT session; nothing has been pushed.

1. Create a **private** empty repository named `plc-collector-go` in your GitLab instance.
2. Extract this ZIP and enter the extracted `plc-collector-go/` directory.
3. Use the `main` branch. Inspect files before staging. With Go 1.27 installed and network access, run `go mod tidy` and commit the generated `go.sum`.
4. Add the GitLab repository as remote and push explicitly:

```bash
git init -b main
git add .
git commit -m "chore: bootstrap standalone PLC4Go collector prototype"
git remote add origin git@gitlab.lab.harald-hiergeist.de:harald-lab/industrial-data-collector-go.git
git push -u origin main
```

The `.gitlab-ci.yml` only tests and builds a Go binary as a short-lived GitLab artifact.
It does NOT publish Docker images, change Kubernetes resources, mirror GitHub, or deploy to production.

For safety, don't put actual PLC connection strings containing credentials in the repository. Use Kubernetes Secrets and mounted files for production configs.
