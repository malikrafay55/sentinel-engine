# Working on Sentinel Engine

Use this repository for source changes. Production deployment and changes to live
paper settings require separate authorization. Keep credentials, local runtime
state, account data, backups, logs, and operational evidence outside this
public repository.

For work explicitly authorized by the repository owner, use the repository
owner's Git author and committer identity. Do not add tool signatures, generated
by footers, or co-author trailers to commits or pull requests. Keep any required
source or license attribution intact. Use an authorized owner connection for
GitHub writes that must appear under the owner account.

Configure each checkout locally before making any commits:

```sh
git config --local user.name malikrafay55
git config --local user.email 150069664+malikrafay55@users.noreply.github.com
git config --local core.hooksPath .githooks
```

The pre-push hook checks commit authors, committers, and co-author trailers.
