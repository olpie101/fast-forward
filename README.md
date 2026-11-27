# Fast Forward
 As library using [goes](https://github.com/modernice/goes) as the base.

 This library implements many interfaces using [nats](https://nats.io/) as the backbone.

## Aggregate model repository

The [`repository`](repository/README.md) package provides an event-sourced model
repository with distributed leases around `Use`. Direct `Save` and `Delete` are
unsupported; all mutations, including soft-delete events, go through `Use`.