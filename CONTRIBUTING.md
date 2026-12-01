# Contributing to Ra

## Overview

Ra is still a maturing project under development, so consider discussing your idea with
the maintainers using [GitHub Discussions](https://github.com/rabbitmq/ra/discussions)
or the [RabbitMQ community Discord server](https://rabbitmq.com/discord).

The process is fairly standard and straightforward:

 * Make sure you (or your employer/client) [sign the Contributor License Agreement](https://github.com/rabbitmq/cla) if needed (see below)
 * Fork the repository
 * Create a branch for your changes
 * Add tests, modify code, refactor, repeat
 * Push your branch
 * Submit a pull request with a reasonably detailed justification of your changes
 * Be patient


## Building

Ra uses [erlang.mk](https://erlang.mk/) for build system. Build it with

``` shell
make
```

Clean compilation artifacts with

``` shell
make clean
```

## Running Tests

```
make tests
```

and then open `logs/index.html` to see test run results.


## Contributor Agreement

Before submitting your first pull request, please submit a signed copy of our
[Contributor Agreement](https://github.com/rabbitmq/cla) over email to `teamrabbitmq </> gmail dot c0m`
with the subject of "RabbitMQ CLA".

Team RabbitMQ will not be able to accept contributions from individuals and legal entities
(companies, non-profits) that haven't signed the CLA.
