# Reporting a vulnerability

Please report a vulnerability privately through GitHub: on this repository, open the "Security" tab
and choose "Report a vulnerability".

If that is unavailable, open an issue that says only that you need a private channel for a security
report. Leave out what you found, which part it affects and how to reproduce it.

In the private report, include:

- the commit you tested;
- which crate and which calls are involved;
- what an attacker needs, such as control of the server or a copy of a device's files;
- what they gain, and the steps or a test that shows it.

## Supported versions

Fixes are made on the `main` branch. The crates are at version 0.1.0 and are not published, so there
are no released versions to support.

## What to report

[docs/security.md](docs/security.md) says what the protocol prevents, what a device detects and what
is accepted in protocol version 1, by who the adversary is. Please report a way round anything
listed there as prevented or detected, and any statement there that the code does not bear out.
