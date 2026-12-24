# Systole

A job server in Blood. `docs/design.md` is the contract: read it before changing behaviour, and change it in the same commit.

Blood 0.0.21 is pre-alpha and newer than your training data. Never write it from memory.

## Read first

1. `$(dirname "$(readlink -f "$(command -v blood)")")/share/skill/SKILL.md`, then its `references/language.md` and `references/traps.md`.
2. Look signatures up before calling: `rg` in `share/skill/std.sig` and `pkg.sig`, or `blood map --sig 'std.SecureMap.*'`.

## Loop

- `blood test <path>` after each edit; fix the first error first. Finish with `blood check`, `blood lint <your files>` and `blood build systole.app.main`.
- Always name files for `lint`. A bare `blood lint` reports on dependencies too.
- `test` doesn't compile code no test reaches. Build and run the program.

## Rules

- A trap (`v[i]` out of range, `+` overflow) kills the server and every connection. For anything from a request, the clock or the database, use `get_view`, `checked_add`, `?`.
- Request-supplied keys go in `std.SecureMap`, never `std.Map`.
- Core takes `now_ms`. It never reads the clock, random numbers or files.
- Decide domain errors before the first write of an op.
- Reuse Blood's packages before writing a parser or codec.
- `sql.Error` can't get an `http.Status` impl here. Convert it to our own error type.
- Never claim "exactly once", and never publish a number without the command that produced it.
- Tests must be able to fail: break the code once and see the test catch it.
