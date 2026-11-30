# Security policy

## Reporting a vulnerability

Please report a security problem privately, never in a public issue, pull request or
comment.

Use GitHub's private vulnerability reporting: open this repository's
[Security tab](https://github.com/frapercan/PROTEA/security), go to **Advisories** and choose
**Report a vulnerability**, or open
<https://github.com/frapercan/PROTEA/security/advisories/new> directly. Only the maintainer
sees the report.

Please include:

- what is affected: the revision or released version, and the file, module, command or
  page;
- how to reproduce it, as small as you can make it;
- what someone could do with it, and anything you know about a fix.

## What happens next

The maintainer answers in the private advisory, confirms or declines the problem, and
agrees with you on a fix and on when it is disclosed. The published advisory credits the
reporter unless the reporter asks not to be named.

## Supported versions

Fixes land on `develop`, the branch the public instance follows. Earlier releases are
not patched separately.

## Scope

The code in this repository, the container images built from it, and the public instance
it deploys (its web pages and its programmatic interface). A secret committed by mistake
counts as a vulnerability: report it the same way.
