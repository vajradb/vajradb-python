# Contributing to vajradb (the Python client)

Report problems and propose changes in [vajradb/vajradb](https://github.com/vajradb/vajradb/issues); link the issue from your pull request.

Pure Python over `pyarrow`, no other runtime dependencies. The tests run the server: point `VAJRADB_SERVER` at a `vajradb-server` binary and run `uv run --python 3.12 pytest` before opening a pull request.

## License and contributor terms

This repository is released under the [Apache License 2.0](LICENSE). By submitting a contribution (code, documentation, tests or anything else) through a pull request, patch or other means, you agree to the following:

1. **You keep your copyright.** Your contribution is licensed to everyone under the Apache License 2.0, the same as the rest of the project.
2. **You also grant the maintainer the right to relicense it.** You grant the person or company that owns the vajradb GitHub organization and publishes VajraDB's releases, and anyone the project is transferred to, a perpetual, worldwide, non-exclusive, royalty-free, irrevocable license to use, copy, modify, distribute and sublicense your contribution, and to release it under other license terms, including commercial or proprietary ones, alongside or instead of the Apache License 2.0. Versions already released under Apache 2.0 stay available under it.
3. **You have the right to contribute it.** The contribution is your own work, or you have permission to submit it under these terms, and it isn't subject to an employer's or anyone else's claim that would conflict with them. If your employer has rights to your work, you have their permission.
4. **Third-party code is marked.** Anything you didn't write yourself is called out in the pull request, with its source and license, and noted in the README. It must be under a license compatible with these terms (Apache-2.0, MIT, BSD or similar).

Sign off each commit to confirm this (`git commit -s`, which adds `Signed-off-by: Your Name <you@example.com>`). Pull requests whose commits aren't signed off can't be merged.

Why: the client stays Apache 2.0, but this keeps the option to offer it, or parts of it, under other terms later without having to find and ask every past contributor.
