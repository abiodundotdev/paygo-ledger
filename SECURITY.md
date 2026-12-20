# Security policy

Please report security issues privately through GitHub's "Report a vulnerability" button on this repository rather than opening a public issue. Reports are acknowledged within 3 working days.

Practices in this repository:
- no secrets in code or configuration files; everything sensitive comes from environment variables or a Kubernetes Secret;
- containers run as a non-root user with a read-only root filesystem;
- dependencies are kept current by Dependabot, and CodeQL scans every pull request.
