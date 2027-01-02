# Rulesets

The branch and tag protection of this repository. GitHub does not read these files: after a change, apply them by hand
(`OWNER/REPO` is the repository; `ID` is from the first command).

```sh
gh api repos/OWNER/REPO/rulesets --jq '.[] | "\(.id) \(.name)"'
gh api -X PUT repos/OWNER/REPO/rulesets/ID --input .github/rulesets/main.json     # POST without /ID the first time
```

A pull request is squashed, and its title (checked by `.github/pr_title.py`) is the commit message. That is a setting of the
repository, not of a ruleset:

```sh
gh api -X PATCH repos/OWNER/REPO -F allow_squash_merge=true -f squash_merge_commit_title=PR_TITLE -f squash_merge_commit_message=COMMIT_MESSAGES
```

`actor_id` of a `RepositoryRole`: 2 is maintain, 5 is admin.
