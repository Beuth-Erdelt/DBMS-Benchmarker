## What and why

<!-- What does this change, and why? Link the issue if there is one. -->

## Checklist

- [ ] Tests added or updated; `python -m unittest discover tests` passes
- [ ] `ruff check .` passes, no new `# noqa` (see [Code style](https://github.com/Beuth-Erdelt/DBMS-Benchmarker/blob/master/docs/CONTRIBUTING.md#code-style))
- [ ] Branch from `dev`, pull request into `dev`; the title says what changes for users (it becomes the line in the release notes)
- [ ] If measured or evaluated numbers change (units, aggregation, formulas, rounding, timers) or metrics are renamed: the affected metrics are named above, and the pull request has the label `changes-numbers`
- [ ] Type of change for the next release (see [Versions and releases](https://github.com/Beuth-Erdelt/DBMS-Benchmarker/blob/master/docs/CONTRIBUTING.md#versions-and-releases)):
  - [ ] patch (fixes that change no numbers, docs, tests, dependencies)
  - [ ] minor (new features, deprecations, every change of measured or evaluated numbers, also by a fix)
  - [ ] major (incompatible change of the public interface, the command, the config files or the result folder; before 1.0 a minor release)
- [ ] Material from others is listed in `THIRD_PARTY.md`
- [ ] I agree that my contribution is licensed under AGPL-3.0-or-later
