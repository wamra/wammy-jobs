# Security policy

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub private vulnerability
reporting: open the repository's **Security** tab and choose **Report a
vulnerability**. Do not open a public issue or pull request for a security
problem.

Include what you ran, what you expected, what happened, the version of the
module, and your operating system.

## Supported versions

Only the latest release (and the current `main`) receives security fixes.

## Scope

wammy-jobs reads and writes its queue database, the lock and worker output files
beside it, and `machine.db` in the machine directory. It opens no network
connection. It starts one kind of program: the command in `Options.Spawn`,
given by your code.

In scope, for example:

- another user of the machine reading or changing files that the library
  created with owner-only permissions on macOS or Linux;
- data stored in a queue making the library itself start a program, or write
  outside the files listed above.

Not in scope:

- Job arguments, checkpoints, errors and worker output are stored as plain
  text by design. Do not put secrets in them.
- Anyone who can write to a queue database can add or change the jobs your
  handlers run. Keep it where only your user can write.
- On Windows the files get the permissions of their folder.
