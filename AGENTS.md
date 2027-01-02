# Agent Guide: Pyjo-Reactor-Twisted

## Overview

`Pyjo.Reactor.Twisted` is a reactor of Pyjoyment on the reactor of Twisted, in
a distribution of its own, as every reactor of Pyjoyment with a dependency is:
Pyjoyment has no runtime dependencies, and one reactor does not pull the
dependencies of another. The conventions are those of Pyjoyment: read its
`AGENTS.md` in the checkout next to this one, `../Pyjoyment/AGENTS.md`.

## How it works

- It is a subclass of `Pyjo.Reactor.Poll`, as `Mojo::Reactor::EV` is of
  `Mojo::Reactor::Poll`: the I/O watchers are descriptors of Twisted
  (`addReader`, `addWriter`), the timers calls of `callLater`.
- The reactor of Twisted is unique in a process, as the default loop of EV, so
  `new()` returns a `Pyjo.Reactor.Poll` object while another object uses it,
  as `Mojo::Reactor::EV->new` does. The fallback is in `__new__`, so that the
  constructor of the class, `Twisted()`, makes the same object as `new()`, as
  Pyjoyment has it: Python does not call `__init__` for an object of another
  class, which `Pyjo.Reactor.Poll.new()` makes whole.
- `reactor.run()` of Twisted cannot run a second time, so `one_tick` runs
  `runUntilCurrent()` and one `doIteration()` of Twisted, and `start` repeats
  `one_tick`, as `Pyjo.Reactor.Poll` does. While the reactor of Twisted runs,
  started by something else, both return right away and `is_running` is true,
  as `Pyjo.Reactor.Asyncio` has it in a running loop of asyncio: the
  `running` of Twisted, which `reactor.run()` sets and the run of
  `doIteration` does not. Without it, `Pyjo.Promise.wait` would repeat a
  `start` that returns right away, and spin, where it returns at once in a
  loop that runs, and `Pyjo.IOLoop.start()` raises `Pyjo.IOLoop already
  running` there.
- Unless the application installed a reactor of Twisted, it installs the one of
  poll, or of select on macOS and where there is no poll, not epoll, the
  default of Twisted on Linux: epoll keeps its state in the kernel, which drops
  a socket that Pyjoyment closes before it removes it, so that the removal
  fails and Twisted keeps the number of the descriptor for the next socket,
  and which the child of a fork, as a worker of `Pyjo.Server.Prefork`, shares
  with its parent. The child gets a waker of its own.
- The reactor of Twisted removes a handle at a hang-up or an error without
  data, as a refused connection, and tells only `connectionLost`, where the
  reactor of poll calls the watcher, which finds the error of the socket and
  tries the next address, so `connectionLost` calls the watcher as the handle
  was watched. macOS hides both, as the reactor of select reports such a socket
  as writable: CI runs on Linux.
- The callbacks that the reactor of Twisted keeps refer to the object weakly,
  as the reactor of Twisted lives as long as the process; a finalizer removes
  the descriptors and cancels the calls of an object that is freed.
- A callback runs in the context of `contextvars` in which it is given, as in
  `Pyjo.Reactor.Poll`, which `_io` and `_timers` keep next to it, as the
  reactor of Twisted calls the descriptors and the calls of `callLater` in the
  context of whoever runs it. A handle and a recurring timer run in a copy of
  it each time, so that a variable that one run sets is not there in the next
  one. `next_tick` and the coroutines have theirs from `Pyjo.Reactor.Poll`.
- Twisted logs every exception of a callback and goes on, `KeyboardInterrupt`
  and `SystemExit` too, so `_call` keeps one that is not an `Exception` while
  `one_tick` runs, which raises it once Twisted has returned.
- `Pyjo.IOLoop` and `Pyjo.Promise.wait` set a handler of `SIGINT` of their own
  where `_interruptible` is true, which calls `_interrupt`: it sets
  `_interrupted` and wakes up the reactor of Twisted with its waker, and
  `one_tick` raises `KeyboardInterrupt` before it waits again, so that Ctrl-C
  never comes inside Twisted.

## Development

The distribution depends on the release of Pyjoyment on PyPI. Its lowest
version is the one that has what the reactor uses, and only `dependencies` of
`pyproject.toml` names it. A pull request of Renovate that raises it is merged
when the reactor needs the newer release, and closed otherwise: Lock file
maintenance moves `uv.lock`, which CI tests with, to the newest release either
way. A change of Pyjoyment that is not released yet would be its Git repository
in `[tool.uv.sources]` of `pyproject.toml`, until its release, and not a path
to the checkout next to this one: uv applies the sources of a dependency of
Git, so whoever installs the reactor from Git would get a subdirectory of this
repository that does not exist. The tests lay the checkout next to this one
over it with `--with-editable`, so that they test what is there:

```sh
mise exec -- uv sync
mise exec -- uv run --with-editable ../Pyjoyment python -m Pyjo.Prove -l -r t
```

Perl's `prove` runs them too, with `.proverc`, under `uv run`, whose `python`
is the one of the environment, where Pyjoyment and the reactor are installed,
so that it needs no `PYTHONPATH`, unlike in Pyjoyment:

```sh
mise exec -- uv run --with-editable ../Pyjoyment prove -r t
```

The tests of Pyjoyment run on this reactor as well, with `PYJO_REACTOR`:

```sh
cd ../Pyjoyment
PYJO_REACTOR=Pyjo.Reactor.Twisted mise exec -- uv run --project ../Pyjo-Reactor-Twisted --with-editable . \
  python -m Pyjo.Prove -l -j 4 -r t
```

The workflow Tests runs the tests of the reactor against the release of
`uv.lock`, without `--with-editable`, so that a pull request tests what an
installation gets, and the suite of Pyjoyment of the tag of that release on
the reactor, or of the commit of `uv.lock` while `[tool.uv.sources]` takes
Pyjoyment from Git, whose development version has no tag. A dispatch with
`pyjoyment-ref`, a branch, a tag or a commit of Pyjoyment, installs its
Pyjoyment of Git over it with `uv run --with`, not editable, as an
installation from Git gets it, and runs the suite of its checkout, so that
what the next release of Pyjoyment breaks is known before the release. It
ends with the job `Tests`, the one check of it that the ruleset of `main`
requires, as in Pyjoyment: it fails when a job of the matrix failed or was
cancelled, so a new version of Python needs no change of the ruleset.

Trunk checks the files with the linters of Pyjoyment, from `.trunk/trunk.yaml`:

```sh
trunk check --all
```

actionlint is the one of the maintained fork kjanat/actionlint, whose releases
continue those of rhysd/actionlint after 1.7.12, as in Pyjoyment: `downloads`
in `.trunk/trunk.yaml` replaces the URLs of the plugin with those of the fork,
whose files have the same names.

Biome formats and lints JSON, Markdown and YAML, with `biome.jsonc`, in the
place of prettier, markdownlint and yamlfmt, as in Pyjoyment, and yamllint
checks what Biome does not, as the duplicated keys. The version of Biome is
the pinned one of `.trunk/trunk.yaml`, where `!` keeps it from
`trunk upgrade`, and which Renovate bumps: the repository has no
`package.json` of its own. Renovate cannot run `biome migrate` nor
`biome format`, so the workflow Biome Migrate runs them with
`npx --yes @biomejs/biome@<version>` of that version, migrates `biome.jsonc`
and formats the files that the new version formats otherwise, which Trunk Check
would fail on, on the branch of Renovate, and commits them with the token of
the workflow, as the author that `gitIgnoredAuthors` of `.renovaterc.json`
names, so that Renovate keeps updating the branch, and starts the checks of the
commit with `workflow_dispatch`; anywhere else, a file that this Biome would
migrate or format fails the check. The token cannot change a workflow, so a
file of `.github/workflows` that the new Biome formats otherwise fails the push
of the commit, and is formatted by hand. The definition of
Biome in `.trunk/trunk.yaml` is the one of Pyjoyment, which explains why it is
not the one of the plugin of Trunk.

Its pyright needs the environment of `uv sync`, `.venv`, which `tool.pyright` of
`pyproject.toml` names, as the reactor imports Pyjoyment and Twisted, while
Pyjoyment has no dependencies to find; Trunk Check of CI runs `uv sync` first.
The examples and the tests, and `docs/conf.py`, are not checked by pyright: for them it takes the
regular package `Pyjo` of Pyjoyment, which hides `Pyjo.Reactor.Twisted` of the
checkout.

The documentation is one page, `docs/index.rst`: the docstrings of the
module, which autodoc imports, and the examples from `examples/`, included,
never copied, as in Pyjoyment. Read the Docs installs it with `uv sync` of `uv.lock` and the
group `docs`, not with pip and a `docs/requirements.txt` as Pyjoyment does,
so that it builds with the versions of the lock, as the workflow Docs does.
The links to the modules of Pyjoyment come from intersphinx, to its stable
version from the stable one, and to latest from the others. The examples are
a rubric, not a section: they follow the docstring of the module, whose
sections are its own, so that a section would be a second title of the page.
The workflow Docs builds it with `-W`, as Read the Docs does, with the
Pyjoyment of `uv.lock`:

```sh
mise exec -- uv run --group docs --with-editable ../Pyjoyment sphinx-build -W --keep-going -b html docs docs/_build/html
```

`t/Reactor_Twisted.py` is the port of `t/mojo/reactor_ev.t` of Mojolicious
9.53, from `t/Pyjo/Reactor_Poll.py` of Pyjoyment, with the differences of
`reactor_ev.t`.
`t/docs/Reactor_Twisted.py` runs the synopsis of the module, in both forms, as
`t/docs` of Pyjoyment does.

## Releases

The releases are those of Pyjoyment, with its workflows: a release is a tag of
the version of `pyproject.toml`, without a `v`, as `0.2.0`, which Automated
version sets with `uv version`, the components of its `--bump` from a list, as
`patch dev` or `minor rc`, or the version of `manual`, in the pull request of
the branch `automated/version`. After a release, a pre-release goes with the
release that it comes before, as PEP 440 orders `0.2.0.dev1` before `0.2.0`,
so `dev` alone after `0.2.0` fails. Automated tag tags the merge commit of
that pull request when it is merged, or with a comment `/tag` of a maintainer
on it, and starts Release on the tag. A development version, as `0.2.1.dev1`,
is not tagged. The version is static in `pyproject.toml`, as `uv version`
cannot set a dynamic one, and `__version__` of the module reads it from the
metadata of the distribution.

Each release has a milestone of GitHub named after its version, as `0.2.1`,
which holds the pull requests and the issues that go into it, so that the
milestone says what the diff and the notes of the release have. A pull
request that a maintainer or an agent opens gets the milestone of the next
release when it is opened, as `gh pr create --milestone 0.2.1`, and so does
the issue that it closes, as the change is then on its way into that
release. A pull request of Renovate, which gives none, gets the milestone of
the next release when it is merged, as an update of a dependency goes into
that release too. An issue alone waits for its triage without a milestone, and
so does a pull request of a workflow, as Automated version, whose change is
the version or the tools of the repository. After a release, its milestone
is closed, and the milestone of the next release is named after the version of
`pyproject.toml` without its pre-release, as `0.2.1` of `0.2.1.dev1`, or the
next patch release while the version is still the one released, and is
renamed when a bump changes it.

Release builds the sdist and the wheel, attests their build provenance with
`actions/attest`, and makes a draft of the GitHub release with them, whose
notes are rewritten before it is published, and an SBOM in SPDX, attested
with them. The module bundles nothing, unlike the package of Pyjoyment, whose
SBOM lists the JavaScript libraries of its package, so the SBOM is what an
installation of the wheel gets: the distribution and its dependencies, as
Pyjoyment and Twisted, at the versions of `uv.lock`, installed in a virtual
environment of their own, which Syft scans. Syft on `uv.lock` itself would
take its dependency groups too, as Sphinx, which an installation does not get.
The sdist does not carry the SBOM, as the one of Pyjoyment does, as it is made
of the wheel, which is built after the sdist.

The workflow PyPI, run manually, publishes the files of the latest published
release, or of the release of the tag of its input, on PyPI once their
attestations of Release verify, in the environment `publishing`, which waits
for an approval and takes `main` and tags only. The trusted publisher of PyPI
names `pypi.yaml` and that environment.

```sh
gh attestation verify pyjo_reactor_twisted-0.2.0.tar.gz -R pyjoyment/Pyjo-Reactor-Twisted
```
