# Contributing

Sensible contributions are welcome. This is a small hobby project, not a
product, so please keep that in mind before opening issues or PRs.

## Before you start

Open an issue first if you're planning anything beyond a trivial fix. Some odd
looking code works around how SDRconnect or FLRig behaves; the comments and
commit messages say where.

## What "sensible" means

- `make ci` passes before you open a PR
- New behaviour has test coverage
- Code follows the existing style: one clear way of doing things, no cleverness
  for its own sake
- Commit messages say *why*, not just *what*

## What won't be accepted

- Anything that lets the radio be moved out of band by default
- Other countries' band plans: the UK one is intentional. Set
  `allow_out_of_band`, or fork and edit `src/band_limits.rs`
- Unsolicited refactoring, abstractions, or "improvements" to things that aren't
  broken

## In short

Don't be a LID.

73 de M7CLG
